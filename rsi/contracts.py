"""Single-source constants, gate codes, exceptions, and shared dataclasses."""

from __future__ import annotations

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
    status: Literal["COMPLETED", "FAILED", "EMPTY_EXIT_EXHAUSTED", "ABORTED"]
    exit_code: int
    tool_calls_count: int = 0
    artifacts_ready: bool = False
    error: str | None = None
    duration_s: float = 0.0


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
