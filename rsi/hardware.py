"""S0 calibration snapshots and S1 handoff. Never import historical health or model data."""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from rsi.adapters.aiperf import as_dict
from rsi.contracts import (
    DELIVERABLE_SCHEMAS,
    S1_CALIBRATIONS,
    S1_MODEL_FIELDS,
    contract_nodes,
    devices_per_node,
    json_equal,
)
from rsi.state_store import _sha256_file
from rsi.wave_scheduler import has_observation

FILE = "hardware_recon.json"
_IDENTITY = ("device_model", "device_memory_mib", "cpu_model", "driver_version")


def current(doc: dict[str, Any]) -> bool:
    try:
        start, end = (datetime.fromisoformat(doc[k]) for k in ("collected_at", "valid_until"))
        return start <= datetime.now(UTC) < end
    except (KeyError, TypeError, ValueError):
        return False


def _measured(root: Path, row: dict[str, Any]) -> bool:
    """Resolve evidence relative to the document that owns the measurement."""
    evidence = as_dict(row.get("evidence"))
    if not (
        row.get("status") == "PASS"
        and row.get("source_tag") == "[MEASURED]"
        and has_observation(as_dict(row.get("values")))
        and evidence
    ):
        return False
    try:
        for name, digest in evidence.items():
            p = root / name
            if (
                Path(name).is_absolute()
                or p.resolve() != p
                or not p.is_file()
                or not p.stat().st_size
            ):
                return False
            if _sha256_file(p) != digest:
                return False
    except (OSError, ValueError, RuntimeError):
        return False
    return True


def _verified(root: Path, row: dict[str, Any], origin: dict[str, str]) -> bool:
    # A successful wrapper does not imply every subtest succeeded. Require both.
    if not _measured(root, row):
        return False
    # A later probe has its own receipt, not the original batch's timestamp.
    run_tag, collected = origin["run_tag"], None
    if "run_tag" in row or "collected_at" in row:
        run_tag = row["run_tag"]
        collected = datetime.fromisoformat(row["collected_at"])
        if not datetime.fromisoformat(origin["collected_at"]) <= collected <= datetime.now(UTC):
            return False
    if not isinstance(run_tag, str) or not run_tag.strip():
        return False
    # Bind each participant to its own managed_cluster_exec output, not just
    # any non-empty log next to a successful receipt.
    outputs = {f"cmd_{node}_{run_tag}.stdout.log" for node in row["nodes"]}
    evidence = row["evidence"]
    files = {root / name for name in evidence}
    (receipt,) = (p for p in files if p.name == "exec_receipt.json")
    if files != {receipt, *(receipt.parent / name for name in outputs)}:
        return False
    r = json.loads(receipt.read_bytes())
    return (
        r["run_tag"] == run_tag
        and (collected is None or datetime.fromisoformat(r["finished_at"]) == collected)
        and r["exit_code"] == 0
        and not r.get("gate_code")
        and r["timed_out"] is False
        and r["interrupted"] is False
        and r["logs_pulled"] is True
        and r["cleanup_succeeded"] is True
        and r["all_devices_clean"] is True
        and r["probe_succeeded"] is True
        and r["run_active"] is False
        and r["healthy"] is True
        and set(row["nodes"]) <= set(r["nodes"])
        and outputs <= {Path(p).name for p in r["pulled_files"]}
    )


def snapshot(source: Path, spec: dict[str, Any]) -> dict[str, Any] | None:
    """Check the archive once, before sealing the eligible rows inside the new case."""
    try:
        source = source.expanduser().resolve()
        doc = json.loads(source.read_bytes())
        target, cluster = spec["target"], spec.get("cluster", {})
        nodes = set(contract_nodes(spec))
        if not (
            doc["schema_version"] == "rsi.hardware_recon.v1"
            and current(doc)
            and doc["run_tag"]
            and doc["hardware_pool"] == target["hardware_pool"]
            and json_equal(doc["devices_per_node"], target["devices_per_node"])
            and nodes
            and len(nodes) == target["node_count"]
            and target["physical_device_count"] == len(nodes) * doc["devices_per_node"]
        ):
            return None
        dpn = target["devices_per_node"]
        identity = {
            node: {"devices_per_node": dpn} | fields
            for node, fields in doc["identity"].items()
            if node in nodes
            and isinstance(fields, dict)
            and all(fields.get(k) for k in _IDENTITY)
            and json_equal(fields.get("devices_per_node", dpn), dpn)
        }
        network = {k: cluster.get(k) for k in ("rdma_devices", "exclude_rdma_devices")}
        origin = {k: doc[k] for k in ("run_tag", "collected_at")}
        rows = {}
        for name, row in doc["measurements"].items():
            try:
                if row["scope"] == "network" and doc["network"] != network:
                    continue
                if row["scope"] not in ("node", "network") or not isinstance(row["nodes"], list):
                    continue
                if not row["nodes"] or not set(row["nodes"]) <= identity.keys():
                    continue
                if _verified(source.parent, row, origin):
                    rows[name] = origin | row
            except (OSError, ValueError, KeyError, TypeError, AttributeError):
                continue  # Missing or damaged evidence affects only this calibration.
        if not rows:
            return None
        return {
            "identity": identity,
            "collected_at": doc["collected_at"],
            "valid_until": doc["valid_until"],
            "measurements": rows,
            "reprobe": sorted(doc["measurements"].keys() - rows.keys()),
        }
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return None


def invalid_reuse(report: dict[str, Any], frozen: dict[str, Any]) -> list[str]:
    """Only accept unchanged rows whose scope matches the current S1 inventory."""
    used = report.get("reused_hardware")
    if not isinstance(used, dict):
        return ["reused_hardware must map names to original measurements"]
    live = {
        n["node_id"]: n
        for n in report["nodes"]
        if isinstance(n, dict) and isinstance(n.get("node_id"), str)
    }
    bad = []
    for name, row in used.items():
        original = frozen.get("measurements", {}).get(name)
        if (
            not original
            or not json_equal(row, original)
            or not all(
                live.get(n, {}).get("healthy") is True
                and all(
                    key in live[n] and json_equal(live[n][key], value)
                    for key, value in frozen["identity"][n].items()
                )
                for n in original["nodes"]
            )
        ):
            bad.append(f"{name}: unverified hardware reuse; remeasure or report unavailable")
    return bad


def recon_errors(
    report: dict[str, Any],
    spec: dict[str, Any],
    case_dir: Path,
    assigned_nodes: Sequence[str] | None,
    assigned: dict[str, Any] | None = None,
) -> list[str]:
    """Account for both the current model's needs and every calibration actually dispatched."""
    required = DELIVERABLE_SCHEMAS["cluster_model_recon.json"]["required"]
    if missing := [k for k in required if k not in report]:
        return missing
    errors = []
    if (
        report["schema_version"] != "rsi.cluster_model_recon.v1"
        or report["case_id"] != spec["case_id"]
    ):
        errors.append("schema_version or case_id")
    nodes, dpn = report["nodes"], report["devices_per_node"]
    if (
        not isinstance(nodes, list)
        or not nodes
        or any(
            not isinstance(n, dict)
            or not isinstance(n.get("node_id"), str)
            or not n["node_id"].strip()
            or not isinstance(n.get("healthy"), bool)
            or not json_equal(n.get("devices_per_node"), dpn)
            for n in nodes
        )
    ):
        return ["nodes (live node_id, devices_per_node, healthy)"]
    ids = {n["node_id"] for n in nodes}
    allowed = set(contract_nodes(spec))
    if len(ids) != len(nodes) or (allowed and not ids <= allowed):
        errors.append("nodes must be distinct and authorized")
    expected = set(assigned_nodes or allowed)
    if expected and ids != expected:
        errors.append(f"nodes differ from dispatch: {sorted(ids ^ expected)}")
    if (
        type(dpn) is not int
        or dpn <= 0
        or dpn != (devices_per_node(spec) or dpn)
        or not json_equal(report["node_count"], len(nodes))
        or not json_equal(report["physical_device_count"], len(nodes) * dpn)
    ):
        errors.append("node_count, devices_per_node, physical_device_count")
    model = as_dict(report["model_recon"])
    errors.extend(f"model_recon.{k}" for k in S1_MODEL_FIELDS if not has_observation(model.get(k)))
    if not has_observation(as_dict(report["software_stack"])):
        errors.append("software_stack")
    # Only a live dispatch has an assignment. Accepted reuse is already sealed.
    if assigned is not None and (assigned or "reused_hardware" in report):
        errors.extend(invalid_reuse(report, assigned))
    new, gaps = report["new_measurements"], report["missing_or_unmeasured_items"]
    if not isinstance(new, dict) or not isinstance(gaps, list):
        return [*errors, "new_measurements (dict), missing_or_unmeasured_items (list)"]
    covered = set(as_dict(report.get("reused_hardware")))
    for name, row in new.items():
        if not _measured(case_dir, as_dict(row)):
            errors.append(
                f"new_measurements.{name}: supply values and case-relative evidence with matching SHA-256 or report a gap"
            )
        covered.add(name)
    for gap in gaps:
        if not all(
            isinstance(v := as_dict(gap).get(k), str) and v.strip() for k in ("item", "reason")
        ):
            errors.append("missing_or_unmeasured_items needs item and reason")
            break
        covered.add(gap["item"])
    assigned = assigned or {}
    needed = set(assigned.get("measurements", {})) | set(assigned.get("reprobe", []))
    for area in S1_CALIBRATIONS:
        keys = as_dict(report["hardware_summary"]).get(area)
        if isinstance(keys, list) and keys and all(isinstance(k, str) and k.strip() for k in keys):
            needed.update(keys)
        else:
            errors.append(f"hardware_summary.{area}: list the measurement or gap keys")
    if dropped := needed - covered:
        errors.append(f"unaccounted hardware: {', '.join(sorted(dropped))}")
    return errors
