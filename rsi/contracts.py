"""Single-source constants, gate codes, exceptions, and shared dataclasses."""

from __future__ import annotations

import asyncio
import contextlib
import os
import re
import signal
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Literal

# 1. Canonical Stage, Mode & Intent Enums
S0_CONTRACT = "S0_CONTRACT"
S1_PREPARE = "S1_PREPARE"
S2_OPTIMIZE = "S2_OPTIMIZE"
S3_INTEGRATE = "S3_INTEGRATE"
S4_FORMAL = "S4_FORMAL"
STAGES: tuple[str, ...] = (
    S0_CONTRACT,
    S1_PREPARE,
    S2_OPTIMIZE,
    S3_INTEGRATE,
    S4_FORMAL,
)

S2_MODE_DEV_OPT = "DEV_OPT"
S2_MODE_DEBUG_FIX = "DEBUG_FIX"
S2_MODES: tuple[str, ...] = (S2_MODE_DEV_OPT, S2_MODE_DEBUG_FIX)

INTENT_BRINGUP = "architecture_bringup"
INTENT_PERF_OPT = "perf_optimization"
ROUND_INTENTS: tuple[str, ...] = (INTENT_BRINGUP, INTENT_PERF_OPT)

Y0_RUNNABLE = "RUNNABLE"
Y0_READY = "READY"
Y0_NOT_RUNNABLE = "NOT_RUNNABLE"
Y0_STATUSES: tuple[str, ...] = (Y0_RUNNABLE, Y0_READY, Y0_NOT_RUNNABLE)

# 2. Canonical 7 Roles & 3 Tiers
TIER_HEAVY = "heavy"
TIER_MEDIUM = "medium"
TIER_LIGHT = "light"
TIERS: tuple[str, ...] = (TIER_HEAVY, TIER_MEDIUM, TIER_LIGHT)

ROLE_ARCHITECT = "architect"
ROLE_SIZING = "sizing"
ROLE_AUDITOR = "auditor"
ROLE_PROFILER = "profiler"
ROLE_WORKER = "worker"
ROLE_E2E = "e2e"
ROLE_IO_SCRIBE = "io_scribe"

ROLE_TIERS: dict[str, Literal["heavy", "medium", "light"]] = {
    ROLE_ARCHITECT: "heavy",
    ROLE_SIZING: "heavy",
    ROLE_AUDITOR: "heavy",
    ROLE_PROFILER: "medium",
    ROLE_WORKER: "medium",
    ROLE_E2E: "medium",
    ROLE_IO_SCRIBE: "light",
}
ROLES: tuple[str, ...] = tuple(ROLE_TIERS.keys())
ZERO_MEMORY_ROLES: frozenset[str] = frozenset({ROLE_AUDITOR, ROLE_PROFILER, ROLE_IO_SCRIBE})
CROSS_ROUND_MEMORY_ROLES: frozenset[str] = frozenset({ROLE_ARCHITECT, ROLE_SIZING})
NO_CLUSTER_ROLES: frozenset[str] = frozenset(
    {ROLE_ARCHITECT, ROLE_SIZING, ROLE_AUDITOR, ROLE_IO_SCRIBE}
)
MODULE_PASS_STATUSES = frozenset({"PASS", "PASSED", "SUCCEEDED", "COMPLETED"})
COUNTER_EVIDENCE_ROLES: frozenset[str] = frozenset({ROLE_PROFILER, ROLE_WORKER, ROLE_E2E})

# 3. Canonical 10 Environment Variables
ENV_CASE_ID = "RSI_CASE_ID"
ENV_ROLE = "RSI_ROLE"
ENV_TASK_ID = "RSI_TASK_ID"
ENV_TIER = "RSI_TIER"
ENV_WORKTREE = "RSI_WORKTREE"
ENV_ALLOWED_NODES = "RSI_ALLOWED_NODES"
ENV_RUN_ID = "RSI_RUN_ID"
ENV_ENGINE_LOG_DIR = "RSI_ENGINE_LOG_DIR"
ENV_CLIENT_RAW_DIR = "RSI_CLIENT_RAW_DIR"
ENV_DISABLE_CLIENT_WARMUP = "RSI_DISABLE_CLIENT_WARMUP"

ALL_ENV_VARS: tuple[str, ...] = (
    ENV_CASE_ID,
    ENV_ROLE,
    ENV_TASK_ID,
    ENV_TIER,
    ENV_WORKTREE,
    ENV_ALLOWED_NODES,
    ENV_RUN_ID,
    ENV_ENGINE_LOG_DIR,
    ENV_CLIENT_RAW_DIR,
    ENV_DISABLE_CLIENT_WARMUP,
)

# 4. Canonical 16 Hard Gate IDs & Exit Codes (Zero Extra Gates Permitted)
G01_CASE_SPEC_INVALID = "G01_CASE_SPEC_INVALID"
G02_CONTRACT_TAMPER_BLOCKED = "G02_CONTRACT_TAMPER_BLOCKED"
G03_CASE_STOPPED_BY_USER = "G03_CASE_STOPPED_BY_USER"
G04_PATH_BOUNDS_OR_SYMLINK = "G04_PATH_BOUNDS_OR_SYMLINK"
G05_PROTECTED_FILE_WRITE = "G05_PROTECTED_FILE_WRITE"
G06_KERNEL_SOURCE_READ_BLOCKED = "G06_KERNEL_SOURCE_READ_BLOCKED"
G07_ARCH_NOTE_ISOLATION = "G07_ARCH_NOTE_ISOLATION"
G08_NODE_LEASE_VIOLATION = "G08_NODE_LEASE_VIOLATION"
G09_WORKTREE_CROSS_WRITE = "G09_WORKTREE_CROSS_WRITE"
G10_SUBAGENT_NESTING_BLOCKED = "G10_SUBAGENT_NESTING_BLOCKED"
G11_DESTRUCTIVE_CMD_FORBIDDEN = "G11_DESTRUCTIVE_CMD_FORBIDDEN"
G12_POSTRUN_DEVICE_NOT_IDLE = "G12_POSTRUN_DEVICE_NOT_IDLE"
G13_ACTIVATION_PROOF_UNMET = "G13_ACTIVATION_PROOF_UNMET"
G14_ACCURACY_OR_TAU_FAILED = "G14_ACCURACY_OR_TAU_FAILED"
G15_FORMAL_CONTRACT_VIOLATION = "G15_FORMAL_CONTRACT_VIOLATION"
G16_AUDITOR_REJECTED = "G16_AUDITOR_REJECTED"

GATE_EXIT_CODES: dict[str, int] = {
    G01_CASE_SPEC_INVALID: 10,
    G02_CONTRACT_TAMPER_BLOCKED: 10,
    G03_CASE_STOPPED_BY_USER: 11,
    G04_PATH_BOUNDS_OR_SYMLINK: 12,
    G05_PROTECTED_FILE_WRITE: 12,
    G06_KERNEL_SOURCE_READ_BLOCKED: 12,
    G07_ARCH_NOTE_ISOLATION: 12,
    G08_NODE_LEASE_VIOLATION: 12,
    G09_WORKTREE_CROSS_WRITE: 12,
    G10_SUBAGENT_NESTING_BLOCKED: 12,
    G11_DESTRUCTIVE_CMD_FORBIDDEN: 12,
    G12_POSTRUN_DEVICE_NOT_IDLE: 13,
    G13_ACTIVATION_PROOF_UNMET: 13,
    G14_ACCURACY_OR_TAU_FAILED: 13,
    G15_FORMAL_CONTRACT_VIOLATION: 13,
    G16_AUDITOR_REJECTED: 14,
}
ALL_GATE_IDS: tuple[str, ...] = tuple(GATE_EXIT_CODES.keys())

INLINE_CONTEXT_MAX_BYTES = 16 * 1024
SCHEMA_UNIT_MISSING = "SCHEMA_UNIT_MISSING"
DEFAULT_SIZING_ABBA_ERROR_TOLERANCE_PCT = 10.0
S1_DESIGN_INPUTS = ("case_spec.json", "cluster_model_recon.json", "workload_replay.json")
S1_DESIGN_OUTPUTS = ("s1_architecture.md", "shelved_hypotheses.json")
S1_MODEL_FIELDS = ("shapes", "precision", "shared_state")
S1_CALIBRATIONS = ("compute", "memory", "communication")
S1_GENERATION_FIELDS = ("source", "window", "concurrency", "start_spread", "release", "refill")
S1_SUPPLY_FIELDS = (
    "window_s",
    "in_flight",
    "waiting_first_token",
    "after_first_token",
    "issued_per_s",
    "completed_per_s",
    "idle_s",
    "unfinished_requests",
)
_S1_GAP = "or {reason, scope} if not observable"
HANDOFF_SCRIPTS = (
    ("launch_script", "engine_launch", "engine_launch.sh"),
    ("bench_script", "client_bench", "client_bench.sh"),
)
HANDOFF_FILES = ("handoff_manifest.json", *(name for _, _, name in HANDOFF_SCRIPTS))
FORMAL_FILES = ("meta_and_git.json", "run_invocation.json", "pre_score_cache_zero.json")


def _topology_sections(spec: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    return [s for k in ("target", "cluster", "hardware") if isinstance(s := spec.get(k), Mapping)]


def contract_nodes(spec: Mapping[str, Any]) -> list[str]:
    """The authorized inventory, independent of live health or an individual lease."""
    return list(
        dict.fromkeys(
            node.strip()
            for source in (spec, *_topology_sections(spec))
            for key in ("allowed_nodes", "nodes", "healthy_nodes")
            if isinstance(source.get(key), list)
            for node in source[key]
            if isinstance(node, str) and node.strip()
        )
    )


def devices_per_node(spec: Mapping[str, Any]) -> int | None:
    for source in (*_topology_sections(spec), spec):
        for key in ("devices_per_node", "gpus_per_node"):
            count = source.get(key)
            if type(count) is int and count > 0:
                return count
        total = source.get("physical_device_count")
        nodes = source.get("node_count") or len(contract_nodes(spec))
        if type(total) is int and type(nodes) is int and total >= nodes > 0 and total % nodes == 0:
            return total // nodes
    return None


def device_capacity(spec: Mapping[str, Any]) -> int:
    """Contract ceiling, not evidence of deployment."""
    for source in (*_topology_sections(spec), spec):
        total, nodes = source.get("physical_device_count"), source.get("node_count")
        if type(total) is int and total > 0:
            return total
        if type(nodes) is int and nodes > 0 and (count := devices_per_node(spec)):
            return nodes * count
    return 0


def json_equal(a: Any, b: Any) -> bool:
    """Compare configuration values exactly: 1 and 1.0 agree, but true and 1 do not."""
    if isinstance(a, Mapping) and isinstance(b, Mapping):
        return a.keys() == b.keys() and all(json_equal(a[k], b[k]) for k in a)
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(json_equal(x, y) for x, y in zip(a, b, strict=True))
    return isinstance(a, bool) == isinstance(b, bool) and a == b


def validate_task_id(task_id: str) -> str:
    """Task IDs are shared by dispatch, worktrees and evidence directories."""
    if (
        not isinstance(task_id, str)
        or task_id == "."
        or ".." in task_id
        or not re.fullmatch(r"[A-Za-z0-9._-]+", task_id)
    ):
        raise ValueError(f"Invalid task_id: {task_id!r}")
    return task_id


class GateError(RuntimeError):
    """Deterministic hard-gate violation carrying a canonical G01..G16 code."""

    def __init__(
        self,
        gate_code: str,
        message: str,
        data: dict[str, Any] | None = None,
    ) -> None:
        if gate_code not in GATE_EXIT_CODES:
            raise ValueError(f"Unknown gate_code: {gate_code!r}")
        super().__init__(f"[{gate_code}] {message}")
        self.gate_code = gate_code
        self.detail = message
        self.data = data or {}

    @property
    def exit_code(self) -> int:
        return GATE_EXIT_CODES[self.gate_code]


class AdapterSchemaError(ValueError):
    """Raised when a raw benchmark export lacks required schema/unit metadata."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"[{code}] {message}")
        self.code = code
        self.detail = message


def _serialize(obj: Any) -> Any:
    if isinstance(obj, Path):
        return str(obj)
    if isinstance(obj, dict):
        return {k: _serialize(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_serialize(v) for v in obj]
    return obj


@dataclass(slots=True)
class SerializableMixin:
    def to_dict(self) -> dict[str, Any]:
        return _serialize(asdict(self))


@dataclass(slots=True)
class GuardDecision(SerializableMixin):
    allowed: bool
    gate_code: str | None = None
    message: str = ""


@dataclass(slots=True)
class SessionResult(SerializableMixin):
    session_id: str
    status: Literal["COMPLETED", "FAILED", "EMPTY_EXIT_EXHAUSTED", "ABORTED", "TIMED_OUT"]
    exit_code: int
    tool_calls_count: int = 0
    artifacts_ready: bool = False
    error: str | None = None
    duration_s: float = 0.0
    lease_wait_s: float = 0.0


@dataclass(slots=True)
class NodePool(SerializableMixin):
    pool_id: str
    task_id: str
    nodes: list[str]
    devices_per_node: int
    topology_tags: list[str] = field(default_factory=list)


@dataclass(slots=True)
class LeaseState(SerializableMixin):
    task_id: str
    nodes: list[str]
    run_tag: str
    started_ts: float
    last_heartbeat_ts: float
    worktree: Path | None = None
    pid: int | None = None


@dataclass(slots=True)
class CleanupReceipt(SerializableMixin):
    logs_pulled: bool
    clean_nodes: list[str]
    newly_quarantined: list[str]
    gate_code: str | None = None


@dataclass(slots=True)
class WaveReport(SerializableMixin):
    succeeded: list[str] = field(default_factory=list)
    failed: list[str] = field(default_factory=list)
    timed_out: list[str] = field(default_factory=list)
    quarantined: list[str] = field(default_factory=list)
    counter_evidences: list[dict[str, Any]] = field(default_factory=list)


@dataclass(slots=True)
class ActivationProofResult(SerializableMixin):
    activated: bool
    gate_code: str | None = None
    observed_value: Any = None
    matched_fallbacks: list[str] = field(default_factory=list)
    reason: str | None = None


@dataclass(slots=True)
class AccuracyGateResult(SerializableMixin):
    passed: bool
    gate_code: str | None = None
    eval_mode: Literal["paired_vs_frozen_base", "gold_labels_not_runnable"] = (
        "paired_vs_frozen_base"
    )
    base_acc: float | None = None
    cand_acc: float = 0.0
    long_ctx_net_loss: int | None = None
    zlib_new_rep: int | None = None
    zlib_total_ratio: float = 0.0
    min_decode_ok: bool = True
    natural_tau: float | None = None
    violations: list[str] = field(default_factory=list)


@dataclass(slots=True)
class BundleVerificationResult(SerializableMixin):
    passed: bool
    gate_code: str | None = None
    commit_c: str = ""
    physical_device_count: int = 0
    metrics: dict[str, float] = field(default_factory=dict)
    activation_ok: bool = True
    accuracy_ok: bool = True
    violations: list[str] = field(default_factory=list)
    workload: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class NormalizedBenchExport(SerializableMixin):
    tool_version: str
    raw_sha256: str
    duration_s: float
    concurrency: int
    warmup_request_count: int
    submission_valid: bool
    is_complete: bool
    was_cancelled: bool
    cancelled_request_count: int
    in_flight_at_exit: int
    total_tok_s: float
    tok_s_per_unit: float
    ttft_ms: float
    tpot_ms: float
    itl_ms: float
    error_rate: float
    client_bottleneck_suspected: bool
    unit_map: dict[str, str] = field(default_factory=dict)
    native_warmup_phase: str | None = field(default=None, kw_only=True)
    profiling_send_s: float | None = field(default=None, kw_only=True)
    workload: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class S1Outcome(SerializableMixin):
    y0_status: Literal["READY", "RUNNABLE", "NOT_RUNNABLE"]
    y0_record_path: Path | None = None
    frozen_base_path: Path | None = None


@dataclass(slots=True)
class S2Outcome(SerializableMixin):
    wave_manifest_path: Path
    approved_task_ids: list[str] = field(default_factory=list)
    shelved_count: int = 0


@dataclass(slots=True)
class S3Outcome(SerializableMixin):
    ok: bool
    s3_bundle_dir: Path | None = None
    commit_c: str | None = None
    locked_operating_point: dict[str, Any] | None = None
    failure_receipt_path: Path | None = None


@dataclass(slots=True)
class FormalOutcome(SerializableMixin):
    ledger_entry_sha256: str | None = None
    audit_verdict: Literal["PASS", "REJECT", "CRASHED"] = "PASS"
    best_champion_updated: bool = False
    frozen_base_newly_locked: bool = False


@dataclass(slots=True)
class DaemonExitStatus(SerializableMixin):
    reason: str
    final_stage: str
    current_round: int
    best_champion: dict[str, Any] | None = None
    working_trunk: dict[str, Any] | None = None


# Shared identity is mandatory even for a negative or incomplete module report.
_MODULE_IDENTITY = ["case_id", "task_id", "round", "attempt", "status"]
DELIVERABLE_SCHEMAS: dict[str, dict[str, Any]] = {
    "case_spec.json": {
        "required": ["schema_version", "framework_version", "case_id", "target", "benchmark"],
        "types": {
            "schema_version": "str ('rsi.case_spec.v1')",
            "framework_version": "str ('v3')",
            "case_id": "str",
            "target": (
                "dict (engine_repo_url, base_commit, node_count, devices_per_node, physical_device_count, "
                "allowed_nodes, optional max_devices_per_instance: int >0)"
            ),
            "benchmark": (
                "dict (tool, scenario, formal_window_spec [optional zero_cache_required: bool, "
                "native_warmup_phase: str (scenario-generated, before profiling), concurrency_levels: "
                "non-empty list[int >0], workload: non-empty dict (e.g. datasets, endpoint_type, "
                "fixed_schedule, extra_inputs, random_seed), streaming: bool, "
                "token_count_source: 'server'|'client'], sla_tiers)"
            ),
            "acceptance_policy": "dict (optional; sizing_abba_error_tolerance_pct: finite float >= 0, default frozen at S0)",
        },
    },
    "cluster_model_recon.json": {
        "required": [
            "schema_version",
            "case_id",
            "nodes",
            "node_count",
            "devices_per_node",
            "physical_device_count",
            "model_recon",
            "software_stack",
            "hardware_summary",
            "new_measurements",
            "missing_or_unmeasured_items",
        ],
        "types": {
            "schema_version": "str ('rsi.cluster_model_recon.v1')",
            "case_id": "str",
            "nodes": "list[dict] (one per assigned node, including unhealthy: node_id, devices_per_node, healthy, topology_tags)",
            "node_count": "int (>0)",
            "devices_per_node": "int (>0)",
            "physical_device_count": "int (>0)",
            "memory_bandwidth_gb_s": "float (optional, [MEASURED])",
            "model_recon": f"dict ({', '.join(S1_MODEL_FIELDS)}; include repetition counts)",
            "software_stack": "dict (live software identity)",
            "hardware_summary": f"dict ({', '.join(S1_CALIBRATIONS)}: lists of measurement or gap keys)",
            "reused_hardware": "dict (when assigned, unchanged measurements matching live nodes)",
            "new_measurements": "dict (name -> status=PASS, source_tag=[MEASURED], values with units, evidence: case-relative path -> SHA-256; {} if none)",
            "missing_or_unmeasured_items": "list[dict] (item, reason; account for every assigned measurement and reprobe by original key)",
        },
    },
    "workload_replay.json": {
        "required": [
            "schema_version",
            "total_requests",
            "input_len_quantiles",
            "output_len_quantiles",
            "generation_rule",
            "joint_distributions",
            "observed_supply",
            "conditional_supply",
            "boundary_notes",
        ],
        "types": {
            "schema_version": "str ('rsi.workload_replay.v1')",
            "total_requests": "int (>0)",
            "input_len_quantiles": "dict (p50, p90, p99, max)",
            "output_len_quantiles": "dict (p50, p90, p99, max)",
            "generation_rule": f"dict ({', '.join(S1_GENERATION_FIELDS)})",
            "joint_distributions": f"dict (groups: name -> requests, input_tokens, hit_tokens, miss_tokens, output_tokens; sums by group) {_S1_GAP}",
            "observed_supply": f"dict ({', '.join(S1_SUPPLY_FIELDS)}; time-weighted means) {_S1_GAP}",
            "conditional_supply": f"dict (conditions, supply; vary concurrency and service time) {_S1_GAP}",
            "boundary_notes": "str (scope, cache assumptions and differences from the contract)",
            "trace_gap": "dict (reason and scope if a contract trace cannot be read)",
            "source_trace_sha256": "str (64-hex, optional; required when replaying a reference trace)",
            "detected_time_unit": "str ('s'|'ms'|'us'|'ns', optional; trace replay)",
            "normalized_duration_s": "float (>=0, optional; trace replay)",
            "block_size": "int (>0, optional; trace replay)",
            "reference_cache": "dict (trace usage: warmup_request_count, observed_requests, hit_rate or null)",
            "cold_cache_estimate": "dict (cold replay: input_tokens, hit_tokens, miss_tokens, hit_rate, uncached_miss_len_quantiles)",
        },
    },
    "accuracy_subset_lock.json": {
        "required": [
            "schema_version",
            "dataset_name",
            "total_questions",
            "min_decode_tokens",
            "full_subset_ids",
            "min_subset_ids",
            "long_context_ids",
            "questions",
        ],
        "types": {
            "schema_version": "str ('rsi.accuracy_subset_lock.v1')",
            "dataset_name": "str",
            "total_questions": "int (>0)",
            "min_decode_tokens": "int (>=2)",
            "full_subset_ids": "list[str]",
            "min_subset_ids": "list[str]",
            "long_context_ids": "list[str]",
            "questions": "list[dict] (question_id, expected_answer, is_long_context)",
        },
    },
    "boot_probe_result.json": {
        "required": ["y0_status", "reason"],
        "types": {
            "y0_status": "str ('RUNNABLE'|'NOT_RUNNABLE'|'BOOT_CRASH')",
            "crashed": "bool (optional)",
            "not_runnable": "bool (optional)",
            "boot_fix_possible": "bool (optional)",
            "reason": "str",
        },
    },
    "y0_escalation_decision.json": {
        "required": ["y0_status", "reason"],
        "types": {
            "y0_status": "str ('NOT_RUNNABLE'|'FAILED')",
            "reason": "str (evidence-backed rationale citing raw failure artifacts)",
        },
    },
    "wave_manifest.json": {
        "required": [
            "case_id",
            "round",
            "attempt",
            "s2_mode",
            "round_intent",
            "base_trunk",
            "tasks",
        ],
        "types": {
            "case_id": "str",
            "round": "int (>=1)",
            "attempt": "int (>=1)",
            "s2_mode": "str ('DEV_OPT'|'DEBUG_FIX')",
            "round_intent": "str ('architecture_bringup'|'perf_optimization')",
            "base_trunk": "dict (commit: 40-hex)",
            "tasks": (
                "list[dict] (task_id, role ['worker'|'profiler'], status, node_count_requested, "
                "pixelwise_exact and activation_proof for workers; per-task status is sole approval source, "
                "no top-level writable approval/exclusion lists)"
            ),
        },
    },
    "shelved_hypotheses.json": {
        "required": ["schema_version", "case_id", "hypotheses"],
        "types": {
            "schema_version": "str ('rsi.shelved_hypotheses.v1')",
            "case_id": "str",
            "hypotheses": "list[dict] (hypothesis_id, category, reason, evidence_path, reopen_condition)",
        },
    },
    "worker_result.json": {
        "required": _MODULE_IDENTITY,
        "optional_by_role": {
            "worker": ["performance_summary", "counter_evidence"],
            "profiler": ["evidence_paths", "counter_evidence"],
        },
        "required_by_role": {
            "worker": [
                *_MODULE_IDENTITY,
                "base_commit_sha",
                "result_commit_sha",
                "pixelwise_exact",
                "activation_verified",
                "activation_proof",
            ],
            "profiler": [*_MODULE_IDENTITY, "performance_summary"],
        },
        "role_notes": {
            "worker": (
                "PASS needs the implementation, activation evidence and launch_delta.json; "
                "support performance claims with raw measurements. For FAIL, report the "
                "failure and counter_evidence, never invent commits or throughput."
            ),
            "profiler": (
                "Report measured metrics in native units with the original evidence. "
                "For FAIL, explain the missing observation; do not invent measurements."
            ),
        },
        "types": {
            "case_id": "str",
            "task_id": "str",
            "round": "int (>=1)",
            "attempt": "int (>=1)",
            "base_commit_sha": "str (40-hex)",
            "result_commit_sha": "str (40-hex)",
            "status": "str ('PASS'|'FAIL')",
            "pixelwise_exact": "bool",
            "activation_verified": "bool",
            "activation_proof": (
                "dict (proof_type ['metric_counter'|'log_marker'|'profiler_symbol'], "
                "locator ['<marker>'|'regex:<pat>'|'<rel_file>::<marker>'], "
                "expected_predicate ['> 0'|'>= N'|'== true'|'present'], forbidden_fallbacks: list[str])"
            ),
            "performance_summary": (
                "dict (non-empty isolated P/D slice metrics, e.g. step_p50_ms, tpot_p50_ms, "
                "ttft_p50_ms, cache_hit_pct; S2 must run isolated slice checks <=120s, never full "
                "P+D 900s formal runs)"
            ),
            "counter_evidence": "dict (non-empty findings keyed by name or observations; omit if none)",
            "evidence_paths": "list[str] (optional; reference existing non-empty evidence)",
        },
    },
    "launch_delta.json": {
        "required": [
            "schema_version",
            "task_id",
            "env_add_or_override",
            "env_remove",
            "cli_args_add",
            "cli_args_remove",
        ],
        "types": {
            "schema_version": "str ('rsi.launch_delta.v1')",
            "task_id": "str",
            "env_add_or_override": "dict[str, str]",
            "env_remove": "list[str]",
            "cli_args_add": "list[str]",
            "cli_args_remove": "list[str]",
            "requires_rebuild": "bool (optional)",
        },
    },
    "sizing_model_state.json": {
        "required": [
            "schema_version",
            "case_id",
            "model_version",
            "calibration_residuals",
            "updated_at",
        ],
        "types": {
            "schema_version": "str ('rsi.sizing_model_state.v1')",
            "case_id": "str",
            "model_version": "int (>=1)",
            "calibration_residuals": "list[dict] (use [] or verified round/attempt references; Python fills ordered facts)",
            "pending_calibrations": "list[dict] (optional; worker/profiler hints, not an approval input)",
            "updated_at": "str (ISO-8601 UTC)",
        },
    },
    "sizing_recommendation.json": {
        "required": ["recommended_operating_point", "narrow_sweep_grid"],
        "types": {
            "recommended_operating_point": (
                "dict (concurrency_c_star: int >0, predicted_tok_s_per_unit: finite float >0, "
                "pool_config: dict)"
            ),
            "narrow_sweep_grid": (
                "list[int | dict (concurrency: int >0, pool_config: dict)] (empty list allowed)"
            ),
        },
    },
    "handoff_manifest.json": {
        "required": ["commit_sha", "sha256_checksums"],
        "types": {
            "commit_sha": "str (40-hex)",
            "nodes": "list[str] (optional, deployed subset of allowed_nodes)",
            "used_gpus": "int (optional >0, required when deployment uses fewer GPUs than full leased nodes; includes P, D, and idle ranks)",
            "merged_task_ids": "list[str] (required in S3)",
            "locked_operating_point": "dict (candidate_concurrency: int, pool_config: dict; required for runnable Y0; in S3 only Python writes this after selection)",
            "scripts": "dict (optional: engine_launch, client_bench; bundle-relative paths)",
            "sha256_checksums": "dict (bundle-relative launch and bench script paths -> 64-hex)",
            "y0_status": "str (S1: 'RUNNABLE'|'NOT_RUNNABLE')",
            "boot_fix_applied": "dict (S1: applied: bool, reason: str)",
        },
    },
    "abba_verdict.json": {
        "required": ["trials"],
        "derived_fields": [
            "passed",
            "abba_verified",
            "workload_sha256",
            "selection_method",
            "concurrency",
            "selected_concurrency",
            "measured_tok_s_per_unit",
            "observed_at_c_star_tok_s_per_unit",
            "signed_error_pct",
            "metrics",
            "pool_config",
            "probed_points",
            "remaining_grid",
        ],
        "types": {
            "trials": (
                "list[dict] (ordered E2E-submitted trials; each requires arm ['A'|'B'|'sweep'], "
                "unique run_id, commit_sha [40-hex], concurrency [int >0], pool_config [dict], "
                "physical_device_count [int >0], client_raw_dir [rel path under client_raw/], "
                "raw_sha256 [64-hex]; E2E must NOT fill workload_sha256, selection "
                "or approval derived fields)"
            ),
            "workload_sha256": "64-hex (Python-derived from the common normalized export workload)",
            "passed": "bool (Python-derived selection validity)",
            "abba_verified": "bool (Python-derived: True iff valid two-arm A/B/B/A comparison ran)",
            "selection_method": "str ('abba_direct'|'narrow_sweep', Python-derived)",
            "selected_concurrency": "int (>0, Python-derived)",
            "measured_tok_s_per_unit": "float (>0, Python-derived C* observation, not sweep winner)",
            "observed_at_c_star_tok_s_per_unit": "float (>0, Python-derived C* candidate observation)",
            "signed_error_pct": "float (Python-derived C* residual)",
            "metrics": "dict[str, float] (Python-derived SLA metrics)",
            "pool_config": "dict (Python-derived selected pool config)",
            "probed_points": "list[dict] (Python-derived verified measured points)",
            "remaining_grid": "list[dict] (Python-derived unmeasured legal grid points)",
        },
    },
    "failure_receipt.json": {
        "required": [
            "failed_stage",
            "triggered_gate_id",
            "failure_category",
            "error_summary",
            "suspected_task_ids",
            "counter_evidence",
        ],
        "types": {
            "failed_stage": "str",
            "triggered_gate_id": "str (from dispatch; G01..G16 or NONE)",
            "failure_category": "str",
            "error_summary": "str",
            "suspected_task_ids": "list[str]",
            "counter_evidence": "dict (evidence_path, observation)",
        },
    },
    "audit_receipt.json": {
        "required": [
            "schema_version",
            "case_id",
            "case_instance_id",
            "verdict",
            "commit_c",
            "run_dir",
            "notes_sha256",
            "files_sha256",
            "token_sha256",
            "signed_at",
        ],
        "types": {
            "schema_version": "str ('rsi.audit_receipt.v1')",
            "case_id": "str",
            "case_instance_id": "str",
            "verdict": "str ('PASS'|'REJECT')",
            "commit_c": "str (40-hex)",
            "run_dir": "str",
            "notes_sha256": "str (64-hex)",
            "files_sha256": "dict[str, str] (paths relative to run_dir)",
            "handoff_manifest_sha256": "str (S4: 64-hex digest of this attempt's S3 manifest)",
            "token_sha256": "str (64-hex)",
            "signed_at": "str (ISO-8601 UTC)",
        },
    },
}


# 6. Unified Managed Process-Group Subprocess Runner
async def _terminate_process_group(
    proc: asyncio.subprocess.Process,
    *,
    grace_s: float = 5.0,
) -> None:
    """Send SIGTERM to process group, wait grace period, then escalate to SIGKILL."""
    if proc.returncode is not None:
        return
    pid = proc.pid
    try:
        os.killpg(pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    except (PermissionError, OSError):
        with contextlib.suppress(ProcessLookupError, OSError):
            proc.terminate()
    try:
        async with asyncio.timeout(grace_s):
            await proc.wait()
            # The CLI may exit before a child has flushed its logs or handled SIGTERM.
            while True:
                os.killpg(pid, 0)
                await asyncio.sleep(0.05)
    except (ProcessLookupError, PermissionError):
        return
    except (TimeoutError, asyncio.CancelledError):
        pass
    try:
        os.killpg(pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    except (PermissionError, OSError):
        with contextlib.suppress(ProcessLookupError, OSError):
            proc.kill()
    with contextlib.suppress(TimeoutError, asyncio.CancelledError, OSError):
        await asyncio.wait_for(proc.wait(), timeout=2.0)


def _open_proc_logs(stdout_path: Path, stderr_path: Path) -> tuple[Any, Any]:
    stdout_path.parent.mkdir(parents=True, exist_ok=True)
    stderr_path.parent.mkdir(parents=True, exist_ok=True)
    out_f = stdout_path.open("wb")
    try:
        err_f = stderr_path.open("wb")
    except Exception:
        out_f.close()
        raise
    return out_f, err_f


async def run_managed_proc(
    argv: Sequence[str],
    *,
    cwd: Path | None = None,
    env: dict[str, str] | None = None,
    stdout_path: Path,
    stderr_path: Path,
    timeout_s: float | None = None,
    pass_fds: tuple[int, ...] = (),
) -> tuple[int, bool]:
    """Run subprocess in its own session with disk-file stdout/stderr and pgid cleanup.

    Writes stdout/stderr directly to disk files (never PIPE + communicate()) so detached
    child processes inheriting fd 1/2 cannot cause EOF deadlocks. Returns ``(exit_code, timed_out)``.
    """
    out_f, err_f = _open_proc_logs(Path(stdout_path), Path(stderr_path))
    with out_f, err_f:
        proc = await asyncio.create_subprocess_exec(
            *[str(arg) for arg in argv],
            stdout=out_f,
            stderr=err_f,
            cwd=str(cwd) if cwd is not None else None,
            env=env,
            start_new_session=True,
            pass_fds=pass_fds,
        )
        try:
            if timeout_s is not None:
                await asyncio.wait_for(proc.wait(), timeout=timeout_s)
            else:
                await proc.wait()
            return int(proc.returncode or 0), False
        except TimeoutError:
            await _terminate_process_group(proc)
            rc = proc.returncode if proc.returncode is not None else 124
            return int(rc), True
        except asyncio.CancelledError:
            await _terminate_process_group(proc)
            raise
