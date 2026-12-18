"""Layer 1 static neutrality, contract parsing, tool header, and KB alias tests (TC-01..TC-05)."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest

from rsi.contracts import G01_CASE_SPEC_INVALID, GateError
from tests.conftest import REAL_REPO_ROOT, build_case_spec

# Forbidden hardcoding rules across framework code, handbooks, generic tools, and tool docs.
# Each entry is (category, compiled_regex).
_NEUTRALITY_RULES: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "hardware_sku",
        re.compile(
            r"\b(?:H100|H200|H800|A100|A800|B100|B200|B300|GB200|GB300|L40S|"
            r"RTX\s*(?:PRO\s*)?\d{4}D?|6KD|MI300X|MI325X|MI350X|"
            r"Ascend\s*910[BC]?|TPUv[456])\b",
            re.IGNORECASE,
        ),
    ),
    (
        "cluster_hostname",
        re.compile(
            r"(?:\b(?:cust-jump|hlj-gpu-\d+|gpu\d{2,3})\b|/gpfsprd\b|/srv/6kd-jump\b)",
            re.IGNORECASE,
        ),
    ),
    (
        "model_name",
        re.compile(
            r"\b(?:DeepSeek[-_ ]?(?:V?\d|R1)|Qwen\d|Llama[-_ ]?[234]|"
            r"GLM[-_ ]?\d|Kimi[-_ ]?K\d|Mistral[-_ ]?\d|Mixtral|Gemma[-_ ]?\d)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "inference_engine",
        re.compile(
            r"\b(?:sglang|vllm|trt[-_]?llm|tensorrt[-_]?llm|lmdeploy|mindie|"
            r"text-generation-inference)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "fixed_operating_point",
        re.compile(
            r'"(?:concurrency(?:_c_star)?|candidate_concurrency|physical_device_count|'
            r'used_gpus|node_count_requested|narrow_sweep_grid)"\s*:\s*(?:\[\s*)?[1-9]\d*\b'
        ),
    ),
    (
        "gpu_gate_bias_prefix",
        re.compile(r"\bGPU_[A-Z0-9_]+\b"),
    ),
)

_SCAN_TEXT_SUFFIXES: frozenset[str] = frozenset({".py", ".md", ".sh", ".json", ".yaml", ".yml"})
_SCAN_ROOTS: tuple[str, ...] = ("rsi", "tools", "docs/tools")

_REQUIRED_TOOL_SCRIPTS: tuple[str, ...] = (
    "managed_cluster_exec.py",
    "openai_accuracy_harness.py",
    "replay_aiperf_trace.py",
    "timeline_clean_pdl.py",
)

_REQUIRED_HEADER_TAGS: tuple[str, ...] = (
    "[Purpose & Supported Protocols]",
    "[CLI Flags, Config JSON & Units]",
    "[Output Files & Exact Schema]",
    "[Timeout/Signal Handling & --run-tag Scoped Cleanup]",
)


def scan_neutrality_violations(repo_root: Path) -> list[str]:
    """Scan rsi/, rsi/handbook/, tools/, and docs/tools/ for scenario/hardware hardcoding."""
    violations: list[str] = []
    seen_files: set[Path] = set()

    for rel_dir in _SCAN_ROOTS:
        scan_dir = repo_root / rel_dir
        if not scan_dir.exists():
            continue
        for file_path in sorted(scan_dir.rglob("*")):
            if not file_path.is_file():
                continue
            if (
                "__pycache__" in file_path.parts
                or file_path.suffix.lower() not in _SCAN_TEXT_SUFFIXES
            ):
                continue
            resolved = file_path.resolve()
            if resolved in seen_files:
                continue
            seen_files.add(resolved)

            rel_display = file_path.relative_to(repo_root)
            text = file_path.read_text(encoding="utf-8", errors="replace")
            for line_no, line in enumerate(text.splitlines(), start=1):
                for category, pattern in _NEUTRALITY_RULES:
                    match = pattern.search(line)
                    if match:
                        violations.append(
                            f"{rel_display}:{line_no} [{category}] matched {match.group(0)!r}"
                        )
    return violations


def validate_tool_header_contract(file_path: Path, *, max_lines: int = 40) -> list[str]:
    """Return missing required 4-section header tags within the first `max_lines` lines."""
    lines = file_path.read_text(encoding="utf-8").splitlines()
    head_text = "\n".join(lines[:max_lines])
    missing = [tag for tag in _REQUIRED_HEADER_TAGS if tag not in head_text]
    if missing:
        return missing

    # Verify the four tags appear in canonical order within the header window.
    positions = [head_text.index(tag) for tag in _REQUIRED_HEADER_TAGS]
    if positions != sorted(positions):
        return ["OUT_OF_ORDER_HEADER_TAGS"]
    return []


# ---------------------------------------------------------------------------
# TC-01: Zero Hardcoding Static Scan
# ---------------------------------------------------------------------------
def test_l1_zero_hardcoding_scan(tmp_path: Path) -> None:
    """TC-01: Repository core/handbooks/tools/tool-docs contain zero hardcoding; scanner catches injections."""
    for required_dir in ("rsi", "rsi/handbook", "tools", "docs/tools"):
        assert (REAL_REPO_ROOT / required_dir).is_dir(), (
            f"Expected scan target directory missing: {required_dir}"
        )

    violations = scan_neutrality_violations(REAL_REPO_ROOT)
    assert violations == [], "Neutrality violations detected:\n" + "\n".join(violations)

    # Mutation check: prove the scanner actually detects each forbidden category.
    dirty_repo = tmp_path / "dirty_repo"
    (dirty_repo / "rsi").mkdir(parents=True)
    (dirty_repo / "tools").mkdir(parents=True)
    (dirty_repo / "docs" / "tools").mkdir(parents=True)

    (dirty_repo / "rsi" / "bad_host.py").write_text(
        'DEFAULT_JUMP = "cust-jump"\nNODE = "gpu105"\n', encoding="utf-8"
    )
    (dirty_repo / "tools" / "bad_hw.py").write_text(
        'SKU = "H100"\nMODEL = "DeepSeek-V4"\nGPU_IDLE_GATE = 1\n', encoding="utf-8"
    )
    (dirty_repo / "docs" / "tools" / "bad_engine.md").write_text(
        "Use sglang on RTX PRO 6000D.\n", encoding="utf-8"
    )

    (dirty_repo / "rsi" / "handbook").mkdir()
    (dirty_repo / "rsi" / "handbook" / "bad_example.md").write_text(
        '{"narrow_sweep_grid": [3, 7], "physical_device_count": 5}\n', encoding="utf-8"
    )
    detected = scan_neutrality_violations(dirty_repo)
    joined = "\n".join(detected)
    for expected_cat in (
        "cluster_hostname",
        "hardware_sku",
        "model_name",
        "inference_engine",
        "gpu_gate_bias_prefix",
        "fixed_operating_point",
    ):
        assert f"[{expected_cat}]" in joined, (
            f"Scanner failed to catch injected category {expected_cat}: {detected}"
        )


# ---------------------------------------------------------------------------
# TC-02: Heterogeneous Contract Parsing & G01 Rejection
# ---------------------------------------------------------------------------
def test_l1_heterogeneous_contract_parsing(tmp_path: Path) -> None:
    """TC-02: Valid heterogeneous v3 specs parse cleanly; missing fields or non-v3 raise G01."""
    from rsi import state_store

    heterogeneous_specs: list[tuple[str, dict[str, Any]]] = [
        (
            "single_node_high_conc",
            build_case_spec(
                case_id="case_single_01",
                node_count=1,
                devices_per_node=4,
                physical_device_count=4,
                concurrency_levels=[1, 4, 16, 64],
                sla_tiers=[
                    {"metric": "ttft_ms", "op": "lte", "threshold": 1500.0, "unit": "ms"},
                    {"metric": "tpot_ms", "op": "lte", "threshold": 30.0, "unit": "ms"},
                ],
                zero_cache_required=True,
            ),
        ),
        (
            "multi_node_disagg",
            build_case_spec(
                case_id="case_multi_02",
                node_count=4,
                devices_per_node=8,
                physical_device_count=32,
                memory_bandwidth_gb_s=3350.0,
                tool="aiperf",
                scenario="agentic_long_context",
                duration_s=900,
                concurrency_levels=[8, 16, 24],
                sla_tiers=[
                    {"metric": "ttft_ms", "op": "lte", "threshold": 3000.0, "unit": "ms"},
                    {"metric": "itl_ms", "op": "lte", "threshold": 45.0, "unit": "ms"},
                    {"metric": "error_rate", "op": "lte", "threshold": 0.001, "unit": "ratio"},
                ],
                zero_cache_required=True,
            ),
        ),
        (
            "compact_non_zero_cache",
            build_case_spec(
                case_id="case_compact_03",
                node_count=2,
                devices_per_node=2,
                physical_device_count=4,
                duration_s=300,
                concurrency_levels=[2, 8],
                sla_tiers=[
                    {"metric": "tpot_ms", "op": "lte", "threshold": 80.0, "unit": "ms"},
                ],
                zero_cache_required=False,
            ),
        ),
    ]

    for label, spec_payload in heterogeneous_specs:
        cdir = tmp_path / label
        cdir.mkdir(parents=True)
        (cdir / "case_spec.json").write_text(json.dumps(spec_payload, indent=2), encoding="utf-8")
        loaded = state_store.load_case_spec(cdir)
        assert loaded["framework_version"] == "v3"
        assert (
            loaded["target"]["physical_device_count"]
            == spec_payload["target"]["physical_device_count"]
        )
        assert loaded["benchmark"]["tool"] == spec_payload["benchmark"]["tool"]
        assert len(loaded["benchmark"]["sla_tiers"]) == len(spec_payload["benchmark"]["sla_tiers"])

    # Invalid contracts must all raise GateError(G01_CASE_SPEC_INVALID).
    def _mutate_missing_tool(d: dict[str, Any]) -> None:
        d["benchmark"].pop("tool", None)

    def _mutate_missing_scenario(d: dict[str, Any]) -> None:
        d["benchmark"].pop("scenario", None)

    def _mutate_empty_sla(d: dict[str, Any]) -> None:
        d["benchmark"]["sla_tiers"] = []

    def _mutate_missing_sla(d: dict[str, Any]) -> None:
        d["benchmark"].pop("sla_tiers", None)

    def _mutate_legacy_v2(d: dict[str, Any]) -> None:
        d["framework_version"] = "v2"

    def _mutate_invalid_device_count(d: dict[str, Any]) -> None:
        d["target"]["physical_device_count"] = 0

    invalid_mutations = (
        ("missing_tool", _mutate_missing_tool),
        ("missing_scenario", _mutate_missing_scenario),
        ("empty_sla", _mutate_empty_sla),
        ("missing_sla", _mutate_missing_sla),
        ("legacy_v2", _mutate_legacy_v2),
        ("zero_devices", _mutate_invalid_device_count),
    )

    for label, mutator in invalid_mutations:
        bad_dir = tmp_path / f"bad_{label}"
        bad_dir.mkdir(parents=True)
        bad_spec = build_case_spec(case_id=f"bad_{label}")
        mutator(bad_spec)
        (bad_dir / "case_spec.json").write_text(json.dumps(bad_spec, indent=2), encoding="utf-8")
        with pytest.raises(GateError) as exc_info:
            state_store.load_case_spec(bad_dir)
        assert exc_info.value.gate_code == G01_CASE_SPEC_INVALID
        assert exc_info.value.exit_code == 10


# ---------------------------------------------------------------------------
# TC-03: tools/*.py First-40-Line Four-Section Header Contract
# ---------------------------------------------------------------------------
def test_l1_tools_header_four_section_contract(tmp_path: Path) -> None:
    """TC-03: All 4 generic scripts in tools/ include the 4 required tags within lines 1..40."""
    tools_dir = REAL_REPO_ROOT / "tools"
    assert tools_dir.is_dir(), "tools/ directory must exist"

    for script_name in _REQUIRED_TOOL_SCRIPTS:
        script_path = tools_dir / script_name
        assert script_path.is_file(), f"Required tool script missing: tools/{script_name}"
        missing = validate_tool_header_contract(script_path, max_lines=40)
        assert missing == [], f"tools/{script_name} violates 4-section header contract: {missing}"

    # Negative check: ensure a script missing a tag or placing it past line 40 is caught.
    bad_script = tmp_path / "bad_tool.py"
    bad_script.write_text(
        '#!/usr/bin/env python3\n"""\n[Purpose & Supported Protocols]\n  demo\n'
        + "\n" * 42
        + '[Timeout/Signal Handling & --run-tag Scoped Cleanup]\n"""\n',
        encoding="utf-8",
    )
    bad_missing = validate_tool_header_contract(bad_script, max_lines=40)
    assert len(bad_missing) == 3


# ---------------------------------------------------------------------------
# TC-04: docs/tools/*.md Required Technical Sections & Neutrality
# ---------------------------------------------------------------------------
def test_l1_docs_tools_neutrality_and_sections() -> None:
    """TC-04: All 4 docs/tools/*.md specs contain required sections and zero hardcoding."""
    docs_dir = REAL_REPO_ROOT / "docs" / "tools"
    expected_docs: dict[str, tuple[int, tuple[tuple[str, ...], ...]]] = {
        "aiperf.md": (
            7,
            (
                ("detect_envelope_version", "flat_summary", "nested_metrics"),
                ("unit", "SCHEMA_UNIT_MISSING"),
                ("--unsafe-override", "submission_valid"),
                ("HF_DATASETS_OFFLINE", "incomplete"),
                ("is_complete", "was_cancelled", "cancelled_request_count", "in_flight"),
                (
                    "RSI_DISABLE_CLIENT_WARMUP",
                    "--warmup-request-count 0",
                    "pre_score_cache_zero.json",
                ),
                ("--streaming", "--use-server-token-count", "CLIENT_BOTTLENECK_SUSPECTED"),
            ),
        ),
        "accuracy_harness.md": (
            5,
            (
                ("pixelwise_exact",),
                ("accuracy_min.jsonl", "full_accuracy.jsonl", "frozen_base.jsonl"),
                ("long_context_net_loss",),
                ("zlib", "min_decode_tokens"),
                ("ignore_eos", "natural_tau"),
            ),
        ),
        "trace_replay.md": (
            3,
            (
                ("--time-unit", "unit"),
                ("--block-size", "p50", "p90", "p99", "max"),
                ("reference_cache", "cold_cache_estimate"),
            ),
        ),
        "cluster_exec.md": (
            4,
            (
                ("--jump-cmd-template",),
                ("RSI_ALLOWED_NODES", "G08_NODE_LEASE_VIOLATION"),
                ("--run-tag", "G11_DESTRUCTIVE_CMD_FORBIDDEN"),
                ("RSI_ENGINE_LOG_DIR", "mem_used_mib", "G12_POSTRUN_DEVICE_NOT_IDLE"),
            ),
        ),
    }

    for doc_name, (min_h2_count, required_token_groups) in expected_docs.items():
        doc_path = docs_dir / doc_name
        assert doc_path.is_file(), f"Missing required tool manual: docs/tools/{doc_name}"
        content = doc_path.read_text(encoding="utf-8")

        h2_headings = [line for line in content.splitlines() if line.startswith("## ")]
        assert len(h2_headings) >= min_h2_count, (
            f"docs/tools/{doc_name} expected >= {min_h2_count} level-2 sections, "
            f"got {len(h2_headings)}: {h2_headings}"
        )

        for token_group in required_token_groups:
            for token in token_group:
                assert token in content, (
                    f"docs/tools/{doc_name} missing required protocol contract token {token!r}"
                )

        # Ensure zero scenario/hardware/engine/hostname hardcoding in this manual.
        for line_no, line in enumerate(content.splitlines(), start=1):
            for category, pattern in _NEUTRALITY_RULES:
                match = pattern.search(line)
                assert match is None, (
                    f"docs/tools/{doc_name}:{line_no} [{category}] leaked {match.group(0)!r}"
                )


# ---------------------------------------------------------------------------
# TC-05: KB Legacy Alias Resolution & Missing Entry Error
# ---------------------------------------------------------------------------
def test_l1_kb_legacy_alias_resolution(tmp_path: Path) -> None:
    """TC-05: Legacy merged KB IDs redirect losslessly to canonical entries; unknown IDs error."""
    from rsi import kb

    kb_dir = tmp_path / "kb_data"
    (kb_dir / "topics").mkdir(parents=True)

    canonical_id = "serving.architecture.colocated_and_conditional_disagg"
    legacy_alias = "legacy.serving.colocated_v1"

    principles_payload = {
        "principles": [
            {
                "id": "P01",
                "name": "Arithmetic Intensity and Roofline",
                "law": "Latency is bounded below by max(FLOP/P_sust, Bytes/BW_eff).",
                "summary": "Roofline bound.",
                "requires_traits": ["general:all"],
            }
        ]
    }
    (kb_dir / "principles.json").write_text(
        json.dumps(principles_payload, indent=2), encoding="utf-8"
    )

    topic_payload = {
        "id": "serving.architecture",
        "domain": "serving",
        "title": "Serving Deployment Topologies",
        "summary": "Colocated vs disaggregated serving pools.",
        "methods": [
            {
                "id": canonical_id,
                "title": "Colocated and Conditional Disaggregation",
                "summary": "Keep short-delta requests colocated to avoid transfer overhead.",
                "requires_traits": ["inter:none"],
                "evidence_tier": "verified",
                "aliases": [legacy_alias],
                "legacy_ids": [legacy_alias],
            }
        ],
    }
    (kb_dir / "topics" / "serving.architecture.json").write_text(
        json.dumps(topic_payload, indent=2), encoding="utf-8"
    )

    idx = kb.kb_index(kb_dir, write=True)
    # If kb_index does not auto-harvest method-level aliases into alias_map, persist alias_map
    # in index.json directly to match TC-05 setup ("含旧版 kb_id 别名与新版规范 kb_id 的临时索引").
    index_path = kb_dir / "index.json"
    if legacy_alias not in idx.get("alias_map", {}):
        disk_index = json.loads(index_path.read_text(encoding="utf-8"))
        alias_map = dict(disk_index.get("alias_map", {}))
        alias_map[legacy_alias] = canonical_id
        disk_index["alias_map"] = alias_map
        index_path.write_text(json.dumps(disk_index, indent=2), encoding="utf-8")

    canon_view = kb.kb_show(kb_dir, canonical_id)
    alias_view = kb.kb_show(kb_dir, legacy_alias)

    assert canon_view["canonical_id"] == canonical_id
    assert canon_view["aliased_from"] is None
    assert alias_view["canonical_id"] == canonical_id
    assert alias_view["aliased_from"] == legacy_alias
    assert alias_view["sha256"] == canon_view["sha256"]
    assert alias_view["content"] == canon_view["content"]

    with pytest.raises((KeyError, ValueError, LookupError, FileNotFoundError)):
        kb.kb_show(kb_dir, "nonexistent.kb.entry.id")


def test_all_roles_kb_and_path_mounting_and_shelved_decoupling(tmp_path: Path) -> None:
    """Verify across all 7 roles and stages that:
    1. Every dispatched prompt mounts existing, non-empty, domain-matched KB & tool_docs paths
       (and never mounts cluster tool_docs on NO_CLUSTER_ROLES or wrong-domain KB files).
    2. Every input_path exists on disk and every output_path stays strictly inside case_dir.
    3. `verifier.resolve_approved_task_ids(wave_manifest)` purely reads per-task `status`
       (`APPROVED_FOR_S3` / `SHELVED`), allows an empty approved set, and raises `GateError(G15)`
       on legacy writable lists, unreviewed statuses, profiler approval, or duplicate task IDs.
    4. `hooks_guard` allows local server `--host 0.0.0.0` while blocking unauthorized remote `--nodes`."""
    import asyncio
    import re

    from rsi import contracts as C
    from rsi import daemon, hooks_guard, state_store, verifier
    from tests.conftest import build_case_spec

    repo_root = Path(__file__).resolve().parent.parent
    seal_root = tmp_path / "seals"
    case_dir = tmp_path / "cases" / "mount_chk"
    seed = build_case_spec(case_id="mount_chk", node_count=2, devices_per_node=8)
    seed["target"]["allowed_nodes"] = ["gpu1", "gpu2"]
    seed_p = tmp_path / "seed.json"
    seed_p.write_text(json.dumps(seed), "utf-8")
    daemon.run_s0_freeze(case_dir, seed_p, seal_root)
    ls = json.loads((case_dir / "loop_state.json").read_text("utf-8"))

    # Expected domain substrings per role (strictly verified against real repo kb/data & docs/tools)
    expected_kb_markers: dict[str, tuple[str, ...]] = {
        C.ROLE_ARCHITECT: ("principles.json", "index.json"),
        C.ROLE_SIZING: (
            "sizing.workload_and_calibration.json",
            "sizing.capacity_and_pd_planning.json",
        ),
        C.ROLE_AUDITOR: (
            "audit.compliance_and_ceilings.json",
            "audit.stats_and_accuracy_gates.json",
        ),
        C.ROLE_PROFILER: (
            "tools.health_and_comm_probes.json",
            "tools.profiling_bench_and_debug.json",
            "e2e.profiling_and_anatomy.json",
            "comm.interconnect_runtime.json",
        ),
        C.ROLE_E2E: (
            "e2e.deploy_and_benchmark.json",
            "e2e.profiling_and_anatomy.json",
            "kvcache.reuse_and_events.json",
            "serving.architecture.json",
            "serving.routing.json",
            "tools.health_and_comm_probes.json",
        ),
        C.ROLE_WORKER: ("principles.json", "index.json"),
        C.ROLE_IO_SCRIBE: (),
    }
    expected_doc_names: dict[str, set[str]] = {
        C.ROLE_ARCHITECT: set(),
        C.ROLE_SIZING: {"trace_replay.md"},
        C.ROLE_AUDITOR: {"aiperf.md", "accuracy_harness.md"},
        C.ROLE_PROFILER: {"cluster_exec.md"},
        C.ROLE_E2E: {"cluster_exec.md", "accuracy_harness.md", "aiperf.md"},
        C.ROLE_WORKER: {"cluster_exec.md", "accuracy_harness.md", "aiperf.md"},
        C.ROLE_IO_SCRIBE: set(),
    }

    captured: list[tuple[str, str, Path]] = []

    def _rec_backend(req: dict[str, Any]) -> C.SessionResult:
        ep = Path(req["envelope_path"])
        captured.append((req["role"], req["task_id"], ep))
        for op in req.get("output_paths", ()):
            p = Path(op)
            p.parent.mkdir(parents=True, exist_ok=True)
            if p.suffix == ".json":
                state_store.atomic_write_json(p, {"ok": True})
            else:
                p.write_text("ok\n", "utf-8")
        return C.SessionResult(f"sid-{req['task_id']}", "COMPLETED", 0, 1, True)

    hooks = daemon.DaemonHooks(
        backend_runner=_rec_backend,
        cluster_exec_fn=lambda **req: C.CleanupReceipt(True, req["nodes"], []),
    )
    in_file = case_dir / "case_spec.json"
    stages_for_role = [
        (C.ROLE_PROFILER, C.S1_PREPARE, "t_prof_s1"),
        (C.ROLE_ARCHITECT, C.S1_PREPARE, "t_arch_s1"),
        (C.ROLE_ARCHITECT, C.S2_OPTIMIZE, "t_arch_s2"),
        (C.ROLE_SIZING, C.S1_PREPARE, "t_sz_s1"),
        (C.ROLE_SIZING, C.S2_OPTIMIZE, "t_sz_s2"),
        (C.ROLE_SIZING, C.S3_INTEGRATE, "t_sz_s3"),
        (C.ROLE_E2E, C.S1_PREPARE, "t_e2e_boot_fix"),
        (C.ROLE_E2E, C.S3_INTEGRATE, "t_e2e_abba"),
        (C.ROLE_WORKER, C.S2_OPTIMIZE, "t_worker_def"),
        (C.ROLE_AUDITOR, C.S4_FORMAL, "t_aud_s4"),
        (C.ROLE_IO_SCRIBE, C.S2_OPTIMIZE, "t_scribe"),
    ]
    for role, stg, tid in stages_for_role:
        ctx = daemon._Ctx(case_dir, repo_root, seal_root, hooks, stg, ls, nodes=["gpu1"])
        out_p = case_dir / "rounds" / f"{tid}_out.json"
        section = {"t_arch_s1": "design", "t_arch_s2": "plan"}.get(tid)
        asyncio.run(ctx.run(role, tid, [in_file], [out_p], architect_section=section))

    assert len(captured) == len(stages_for_role)
    sec_re = re.compile(r"^###?\s+(.+)$", re.MULTILINE)
    path_re = re.compile(r"`(/[^`\n]+)`")

    for role, tid, ep in captured:
        txt = ep.read_text("utf-8")
        headers = list(sec_re.finditer(txt))
        sections: dict[str, str] = {}
        for idx, m in enumerate(headers):
            end = headers[idx + 1].start() if idx + 1 < len(headers) else len(txt)
            sections[m.group(1).strip()] = txt[m.end() : end]

        hb_paths = [Path(p) for p in path_re.findall(sections.get("Who You Are (Role & Tier)", ""))]
        in_paths = [Path(p) for p in path_re.findall(sections.get("Required Input Files", ""))]
        out_paths = [
            Path(p)
            for p in path_re.findall(sections.get("What to Deliver & Exact Output Paths", ""))
        ]
        kb_paths = [
            Path(p) for p in path_re.findall(sections.get("3.2 Knowledge Base Navigation", ""))
        ]
        doc_paths = [Path(p) for p in path_re.findall(sections.get("3.3 Tool Documentation", ""))]

        assert len(hb_paths) == 1 and hb_paths[0].is_file() and hb_paths[0].name == f"{role}.md"
        assert in_paths, f"{tid} missing Required Input Files"
        incidents = repo_root / "kb/data/topics/e2e.incidents.json"
        assert (incidents in in_paths) == (role == C.ROLE_E2E)
        for ip in in_paths:
            assert ip.exists(), f"{tid} input path missing on disk: {ip}"
        for op in out_paths:
            assert op.resolve(strict=False).is_relative_to(case_dir.resolve()), (
                f"{tid} output path escaped case_dir: {op}"
            )
        for kp in kb_paths:
            assert kp.is_file() and kp.stat().st_size > 0, f"{tid} invalid KB path: {kp}"
            assert kp.resolve().is_relative_to((repo_root / "kb").resolve()), (
                f"{tid} KB path outside repo kb/: {kp}"
            )
        for dp in doc_paths:
            assert dp.is_file() and dp.stat().st_size > 0, f"{tid} invalid tool doc path: {dp}"
            assert dp.resolve().is_relative_to((repo_root / "docs" / "tools").resolve()), (
                f"{tid} tool doc outside docs/tools/: {dp}"
            )

        kb_names = {p.name for p in kb_paths}
        if tid == "t_sz_s1":
            assert kb_names == {"sizing.workload_and_calibration.json"}
            assert "controlled_pd_stress_calibration" not in txt
            assert "trace_replay_and_arrival_modeling" in txt
        elif role == C.ROLE_ARCHITECT:
            # Let the case determine which topics to investigate.
            assert kb_names == set(expected_kb_markers[role])
        else:
            assert set(expected_kb_markers[role]) <= kb_names, (role, tid, kb_names)
        doc_names = {p.name for p in doc_paths}
        assert doc_names == expected_doc_names[role], (
            f"{role} ({tid}) wrong tool_docs: got {doc_names}, expected {expected_doc_names[role]}"
        )
        if role in C.NO_CLUSTER_ROLES:
            assert "cluster_exec.md" not in doc_names

    # Verify pure single-source approval resolution from per-task wave_manifest.json status only
    wm = {
        "round": 1,
        "tasks": [
            {"task_id": "r1_w1", "role": "worker", "status": "APPROVED_FOR_S3"},
            {"task_id": "r1_w2", "role": "worker", "status": "APPROVED_FOR_S3"},
        ],
    }
    assert verifier.resolve_approved_task_ids(wm) == ["r1_w1", "r1_w2"]

    # Legal empty approval set: all worker tasks explicitly reviewed as SHELVED
    wm_all_shelved = {
        "round": 1,
        "tasks": [{"task_id": "r1_w1", "role": "worker", "status": "SHELVED"}],
    }
    assert verifier.resolve_approved_task_ids(wm_all_shelved) == []

    # Invalid/unreviewed manifests, legacy writable approval/exclusion lists (even empty),
    # profiler approvals, and duplicate task_ids MUST raise GateError(G15).
    invalid_manifests: tuple[tuple[str, dict[str, Any]], ...] = (
        (
            "legacy_approved_list",
            {
                "round": 1,
                "approved_task_ids": ["r1_w1"],
                "tasks": [{"task_id": "r1_w1", "role": "worker", "status": "APPROVED_FOR_S3"}],
            },
        ),
        (
            "legacy_empty_approved_list",
            {
                "round": 1,
                "approved_task_ids": [],
                "tasks": [{"task_id": "r1_w1", "role": "worker", "status": "SHELVED"}],
            },
        ),
        (
            "legacy_drop_and_shelve_list",
            {
                "round": 1,
                "drop_and_shelve_task_ids": [],
                "tasks": [{"task_id": "r1_w1", "role": "worker", "status": "SHELVED"}],
            },
        ),
        (
            "unreviewed_passed_status",
            {
                "round": 1,
                "tasks": [{"task_id": "r1_w1", "role": "worker", "status": "PASSED"}],
            },
        ),
        (
            "unreviewed_pending_status",
            {
                "round": 1,
                "tasks": [{"task_id": "r1_w1", "role": "worker", "status": "PENDING"}],
            },
        ),
        (
            "profiler_cannot_be_approved",
            {
                "round": 1,
                "tasks": [{"task_id": "r1_p1", "role": "profiler", "status": "APPROVED_FOR_S3"}],
            },
        ),
        (
            "duplicate_task_ids",
            {
                "round": 1,
                "tasks": [
                    {"task_id": "r1_w1", "role": "worker", "status": "APPROVED_FOR_S3"},
                    {"task_id": "r1_w1", "role": "worker", "status": "SHELVED"},
                ],
            },
        ),
    )
    for bad_label, bad_wm in invalid_manifests:
        with pytest.raises(GateError) as exc_info:
            verifier.resolve_approved_task_ids(bad_wm)
        assert exc_info.value.gate_code == C.G15_FORMAL_CONTRACT_VIOLATION, bad_label

    # Verify hooks_guard `--host 0.0.0.0` (both local and unquoted inside `ssh gpu1 ...`) vs unauthorized target
    state_store.atomic_write_json(
        case_dir / "node_leases.json",
        {
            n: {"node_id": n, "status": "LEASED", "task_id": "s1_e2e_test", "run_tag": "rt1"}
            for n in ("gpu1", "gpu2")
        },
    )
    ev_local_host = {
        "role": C.ROLE_E2E,
        "stage": C.S1_PREPARE,
        "task_id": "s1_e2e_test",
        "tool_name": "exec",
        "tool_args": {"command": "python3 -m sglang.launch_server --host 0.0.0.0 --port 30000"},
        "case_dir": str(case_dir),
        "repo_root": str(repo_root),
        "allowed_nodes": "gpu1",
    }
    assert hooks_guard.check_pre_tool_use(ev_local_host).allowed is True
    for ssh_good in (
        "ssh gpu1 python3 -m sglang.launch_server --host 0.0.0.0 --port 30000",
        "ssh gpu1 'python3 -m sglang.launch_server --host 0.0.0.0 --port 30000'",
        "ssh gpu1 'ssh gpu2 hostname'",
    ):
        ev_g = dict(ev_local_host, allowed_nodes="gpu1,gpu2", tool_args={"command": ssh_good})
        assert hooks_guard.check_pre_tool_use(ev_g).allowed is True, ssh_good
    for ssh_bad in (
        "ssh gpu1 ssh gpu99 hostname",
        "ssh gpu1 'ssh gpu99 hostname'",
        {"argv": ["ssh", "gpu1", "ssh gpu99 hostname"]},
        "python3 tools/managed_cluster_exec.py --nodes gpu1 --cmd 'ssh gpu99 hostname'",
    ):
        ta = ssh_bad if isinstance(ssh_bad, dict) else {"command": ssh_bad}
        ev_b = dict(ev_local_host, allowed_nodes="gpu1,gpu2", tool_args=ta)
        assert hooks_guard.check_pre_tool_use(ev_b).allowed is False, ssh_bad
    ev_bad_remote = dict(ev_local_host)
    ev_bad_remote["tool_args"] = {
        "command": "python3 tools/managed_cluster_exec.py --nodes gpu99 --cmd true"
    }
    assert hooks_guard.check_pre_tool_use(ev_bad_remote).allowed is False


# ---------------------------------------------------------------------------
# Architect Section Dispatch, Parser Edges, Schemas, G01 & Board No-Guess
# ---------------------------------------------------------------------------
def test_l1_architect_section_dispatch_and_isolation(tmp_path: Path) -> None:
    """Real Architect envelopes inject Common + 1 task section only; other roles keep full nav."""
    import asyncio

    from rsi import agent_runner as AR
    from rsi import contracts as C

    hb_path = REAL_REPO_ROOT / "rsi" / "handbook" / "architect.md"
    parsed = AR.parse_architect_handbook(hb_path.read_text(encoding="utf-8"))
    assert set(parsed) == {"common", "design", "y0_escalation", "plan", "debug_fix", "review"}

    case_dir = tmp_path / "cases" / "arch_iso"
    case_dir.mkdir(parents=True)
    s1, s2, do, df = C.S1_PREPARE, C.S2_OPTIMIZE, C.S2_MODE_DEV_OPT, C.S2_MODE_DEBUG_FIX
    modes = ("design", "y0_escalation", "plan", "debug_fix", "review")
    cases = (
        ("s1_architect", s1, None, "design", "s1_architecture.md"),
        ("s1_architect_y0_escalation", s1, None, "y0_escalation", "y0_escalation_decision.json"),
        ("preview_plan", s2, do, "plan", "wave_manifest.json"),
        ("r1_a2_architect_plan", s2, df, "debug_fix", "wave_manifest.json"),
        ("r1_a1_decision", s2, do, "review", "wave_manifest.json"),
        ("r1_a2_architect_review", s2, df, "review", "wave_manifest.json"),
    )
    common_t, common_b = parsed["common"]
    for tid, stg, mode, exp_mode, out_name in cases:
        ep = AR.build_dispatch_envelope(
            case_dir,
            task_id=tid,
            role=C.ROLE_ARCHITECT,
            tier=C.TIER_HEAVY,
            stage=stg,
            s2_mode=mode,
            architect_section=exp_mode,
            round_intent=C.INTENT_PERF_OPT if stg == s2 else None,
            input_paths=[str(case_dir / "case_spec.json")],
            kb_nav={},
            tool_docs=[],
            output_paths=[str(case_dir / out_name)],
            repo_root=REAL_REPO_ROOT,
        )
        txt = ep.read_text(encoding="utf-8")
        assert f"`{hb_path}`" in txt and "read before acting" not in txt
        guidance = txt.split("### Active Role Guidance (Injected from Handbook)", 1)[1].split(
            "### Required Input Files", 1
        )[0]
        h4s = [ln[5:] for ln in guidance.splitlines() if ln.startswith("#### ")]
        exp_t, exp_b = parsed[exp_mode]
        assert h4s == [common_t, exp_t], f"{tid}: expected Common + {exp_mode}, got {h4s}"
        assert common_b in guidance and exp_b in guidance
        for other in modes:
            if other != exp_mode:
                ot, ob = parsed[other]
                assert f"#### {ot}" not in guidance and ob not in guidance, f"{tid} leaked {other}"
        if out_name == "wave_manifest.json":
            sb = txt.split("### Required Deliverable JSON Schemas", 1)[1].split("## 2.", 1)[0]
            assert "`approved_task_ids`" not in sb and "`drop_and_shelve_task_ids`" not in sb

    prof_ep = AR.build_dispatch_envelope(
        case_dir,
        task_id="s1_profiler",
        role=C.ROLE_PROFILER,
        tier=C.TIER_MEDIUM,
        stage=s1,
        s2_mode=None,
        round_intent=None,
        input_paths=[],
        kb_nav={},
        tool_docs=[],
        output_paths=[str(case_dir / "cluster_model_recon.json")],
        repo_root=REAL_REPO_ROOT,
    )
    prof_txt = prof_ep.read_text(encoding="utf-8")
    assert "### Active Role Guidance (Injected from Handbook)" not in prof_txt
    assert f"`{REAL_REPO_ROOT / 'rsi/handbook/profiler.md'}`" in prof_txt

    with pytest.raises(GateError) as g07_p:
        AR.build_dispatch_envelope(
            case_dir,
            task_id="s2_w1",
            role=C.ROLE_WORKER,
            tier=C.TIER_MEDIUM,
            stage=s2,
            s2_mode=do,
            round_intent=C.INTENT_PERF_OPT,
            input_paths=["/tmp/architect_notes.md"],
            kb_nav={},
            tool_docs=[],
            output_paths=[],
            repo_root=REAL_REPO_ROOT,
        )
    assert g07_p.value.gate_code == C.G07_ARCH_NOTE_ISOLATION
    for zm_role in C.ZERO_MEMORY_ROLES:
        with pytest.raises(GateError) as g07_z:
            asyncio.run(
                AR.invoke_agent(
                    case_dir=case_dir,
                    role=zm_role,
                    tier=C.ROLE_TIERS[zm_role],
                    task_id=f"zm_{zm_role}",
                    envelope_path=prof_ep,
                    resume_id="stale-sid",
                )
            )
        assert g07_z.value.gate_code == C.G07_ARCH_NOTE_ISOLATION


def test_l1_architect_handbook_parser_edges(tmp_path: Path) -> None:
    """Parser ignores fenced headings, demotes inner headings, and rejects missing/dup/empty."""
    from rsi import agent_runner as AR
    from rsi import contracts as C

    base = (
        "## Common · c\nc body\n#### Inner\nnote\n"
        "## Design\nd body\n### Y0_ESCALATION\ny body\n"
        "## Plan\np body\n```md\n## Fake\n### DEBUG_FIX\n```\n### DEBUG_FIX\nf body\n"
        "## Review\nr body\n"
    )
    secs = AR.parse_architect_handbook(base)
    assert "###### Inner" in secs["common"][1]
    assert "## Fake" in secs["plan"][1] and secs["debug_fix"][1] == "f body"

    bad_cases = (
        ("missing_h2", base.replace("## Review\nr body\n", "")),
        ("unexpected_h2", base + "## Extra\nx\n"),
        ("dup_h2", base + "## Plan\np2\n"),
        ("missing_debug_fix", base.replace("### DEBUG_FIX\nf body\n", "")),
        ("missing_y0", base.replace("### Y0_ESCALATION\ny body\n", "")),
        (
            "dup_debug_fix",
            base.replace("### DEBUG_FIX\nf body\n", "### DEBUG_FIX\nf1\n### DEBUG_FIX\nf2\n"),
        ),
        (
            "dup_y0",
            base.replace(
                "### Y0_ESCALATION\ny body\n", "### Y0_ESCALATION\ny1\n### Y0_ESCALATION\ny2\n"
            ),
        ),
        ("empty_section", base.replace("c body\n#### Inner\nnote\n", "\n")),
    )
    case_dir = tmp_path / "cases" / "bad_hb"
    case_dir.mkdir(parents=True)
    for label, md in bad_cases:
        with pytest.raises(ValueError, match=r"(?i)architect handbook"):
            AR.parse_architect_handbook(md)
        bad_repo = tmp_path / f"repo_{label}"
        (bad_repo / "rsi" / "handbook").mkdir(parents=True)
        (bad_repo / "rsi" / "handbook" / "architect.md").write_text(md, encoding="utf-8")
        with pytest.raises(ValueError):
            AR.build_dispatch_envelope(
                case_dir,
                task_id="r1_a1_architect_plan",
                architect_section="plan",
                role=C.ROLE_ARCHITECT,
                tier=C.TIER_HEAVY,
                stage=C.S2_OPTIMIZE,
                s2_mode=C.S2_MODE_DEV_OPT,
                round_intent=C.INTENT_PERF_OPT,
                input_paths=[],
                kb_nav={},
                tool_docs=[],
                output_paths=[],
                repo_root=bad_repo,
            )


def test_l1_schemas_and_normalized_export_workload(capsys: pytest.CaptureFixture[str]) -> None:
    """Single-source DELIVERABLE_SCHEMAS, CLI --schema, and NormalizedBenchExport.workload."""
    from dataclasses import fields

    from rsi import __main__ as cli
    from rsi import contracts as C

    assert C.DEFAULT_SIZING_ABBA_ERROR_TOLERANCE_PCT == 10.0
    assert [f.name for f in fields(C.NormalizedBenchExport)][-1] == "workload"
    exp = C.NormalizedBenchExport(
        tool_version="0.13",
        raw_sha256="a" * 64,
        duration_s=60.0,
        concurrency=8,
        warmup_request_count=0,
        submission_valid=True,
        is_complete=True,
        was_cancelled=False,
        cancelled_request_count=0,
        in_flight_at_exit=0,
        total_tok_s=800.0,
        tok_s_per_unit=100.0,
        ttft_ms=100.0,
        tpot_ms=10.0,
        itl_ms=10.0,
        error_rate=0.0,
        client_bottleneck_suspected=False,
    )
    assert exp.workload == {} and exp.to_dict()["workload"] == {}

    wm = C.DELIVERABLE_SCHEMAS["wave_manifest.json"]
    for legacy_k in ("approved_task_ids", "drop_and_shelve_task_ids"):
        assert legacy_k not in wm["required"] and legacy_k not in wm["types"]
    av = C.DELIVERABLE_SCHEMAS["abba_verdict.json"]
    assert av["required"] == ["trials"]
    assert {"passed", "abba_verified", "selected_concurrency", "remaining_grid"} <= set(
        av["derived_fields"]
    )
    assert "source_trace_sha256" not in C.DELIVERABLE_SCHEMAS["workload_replay.json"]["required"]
    assert C.DELIVERABLE_SCHEMAS["y0_escalation_decision.json"]["required"] == [
        "y0_status",
        "reason",
    ]

    assert cli.main(["init", "--schema"]) == 0
    props = json.loads(capsys.readouterr().out)["properties"]
    target = props["target"]
    assert "max_devices_per_instance" not in target["required"]
    assert "default" not in target["properties"]["max_devices_per_instance"]
    tol_p = props["acceptance_policy"]["properties"]["sizing_abba_error_tolerance_pct"]
    assert tol_p == {"type": "number", "minimum": 0, "default": 10.0}
    fws_p = props["benchmark"]["properties"]["formal_window_spec"]["properties"]
    assert fws_p["concurrency_levels"] == {
        "type": "array",
        "minItems": 1,
        "items": {"type": "integer", "minimum": 1},
    }
    wl_s = fws_p["workload"]
    assert wl_s["type"] == "object" and wl_s["minProperties"] == 1 and "default" not in wl_s
    assert {"datasets", "endpoint_type", "fixed_schedule", "extra_inputs", "random_seed"} <= set(
        wl_s["properties"]
    )
    assert fws_p["streaming"] == {"type": "boolean"}
    assert fws_p["token_count_source"] == {"type": "string", "enum": ["server", "client"]}

    assert cli.main(["verify-bundle", "--schema", "--mode", "s3_gate"]) == 0
    assert json.loads(capsys.readouterr().out)["abba_verdict_schema"]["required"] == ["trials"]


def test_l1_case_spec_window_and_tolerance_g01(tmp_path: Path) -> None:
    """load_case_spec aligns concurrency_levels, workload, streaming, token_count_source & tol."""
    from rsi import state_store

    def _load(label: str, spec: dict[str, Any], raw: str | None = None) -> dict[str, Any]:
        cdir = tmp_path / label
        cdir.mkdir(parents=True)
        (cdir / "case_spec.json").write_text(raw or json.dumps(spec), encoding="utf-8")
        return state_store.load_case_spec(cdir)

    # Undeclared legacy contract loads cleanly with zero synthesized defaults.
    legacy = build_case_spec(case_id="ok_legacy")
    legacy.pop("acceptance_policy", None)
    legacy["benchmark"]["formal_window_spec"].pop("concurrency_levels", None)
    loaded = _load("ok_legacy", legacy)
    assert "max_devices_per_instance" not in loaded["target"]
    fws_leg = loaded["benchmark"]["formal_window_spec"]
    for k in ("concurrency_levels", "workload", "streaming", "token_count_source"):
        assert k not in fws_leg

    # Valid declared optional fields.
    full = build_case_spec(case_id="ok_full", concurrency_levels=[1, 8, 32])
    full["target"]["max_devices_per_instance"] = full["target"]["devices_per_node"]
    full["acceptance_policy"]["sizing_abba_error_tolerance_pct"] = 0
    full["benchmark"]["formal_window_spec"].update(
        {
            "workload": {
                "datasets": [{"name": "main", "dataset": "ds_v1"}],
                "endpoint_type": "chat",
                "fixed_schedule": False,
                "extra_inputs": {"ignore_eos": True},
                "random_seed": 20260707,
                "timing_mode": "replay",
            },
            "streaming": True,
            "token_count_source": "server",
        }
    )
    loaded = _load("ok_full", full)
    assert loaded["target"] == full["target"]
    fws_ok = loaded["benchmark"]["formal_window_spec"]
    assert fws_ok["streaming"] is True and fws_ok["token_count_source"] == "server"

    alt = build_case_spec(case_id="ok_alt", concurrency_levels=[4])
    alt["acceptance_policy"]["sizing_abba_error_tolerance_pct"] = 12.5
    alt["benchmark"]["formal_window_spec"].update(
        {"workload": {"random_seed": 0}, "streaming": False, "token_count_source": "client"}
    )
    assert _load("ok_alt", alt)["benchmark"]["formal_window_spec"]["token_count_source"] == "client"

    def _tol(v: Any):
        return lambda d: d["acceptance_policy"].__setitem__("sizing_abba_error_tolerance_pct", v)

    def _fws(k: str, v: Any):
        return lambda d: d["benchmark"]["formal_window_spec"].__setitem__(k, v)

    bad_mutators = (
        ("instance_bool", lambda d: d["target"].update(max_devices_per_instance=True)),
        ("instance_zero", lambda d: d["target"].update(max_devices_per_instance=0)),
        ("instance_null", lambda d: d["target"].update(max_devices_per_instance=None)),
        ("tol_neg", _tol(-0.1)),
        ("tol_bool", _tol(True)),
        ("tol_str", _tol("10.0")),
        ("tol_null", _tol(None)),
        ("fws_str", lambda d: d["benchmark"].__setitem__("formal_window_spec", "bad")),
        ("zero_conflict", _fws("zero_cache_required", False)),
        ("zero_not_bool", _fws("zero_cache_required", 1)),
        ("native_blank", _fws("native_warmup_phase", " ")),
        ("native_flag", _fws("native_warmup_phase", True)),
        ("cl_empty", _fws("concurrency_levels", [])),
        ("cl_null", _fws("concurrency_levels", None)),
        ("cl_scalar", _fws("concurrency_levels", 16)),
        ("cl_zero", _fws("concurrency_levels", [8, 0])),
        ("cl_neg", _fws("concurrency_levels", [-4])),
        ("cl_bool", _fws("concurrency_levels", [True])),
        ("cl_float", _fws("concurrency_levels", [8.0])),
        ("cl_str", _fws("concurrency_levels", ["8"])),
        ("wl_empty", _fws("workload", {})),
        ("wl_null", _fws("workload", None)),
        ("wl_list", _fws("workload", ["chat"])),
        ("wl_blank_key", _fws("workload", {" ": "x"})),
        ("wl_null_val", _fws("workload", {"endpoint_type": None})),
        ("wl_placeholder", _fws("workload", {"endpoint_type": "TBD"})),
        ("wl_empty_ds", _fws("workload", {"datasets": []})),
        ("wl_bad_ep", _fws("workload", {"endpoint_type": 1})),
        ("wl_bad_fixed", _fws("workload", {"fixed_schedule": "true"})),
        ("wl_bad_extra", _fws("workload", {"extra_inputs": "k:v"})),
        ("wl_bool_seed", _fws("workload", {"random_seed": True})),
        ("wl_str_seed", _fws("workload", {"random_seed": "42"})),
        ("stream_null", _fws("streaming", None)),
        ("stream_int", _fws("streaming", 1)),
        ("stream_str", _fws("streaming", "true")),
        ("tcs_null", _fws("token_count_source", None)),
        ("tcs_upper", _fws("token_count_source", "SERVER")),
        ("tcs_other", _fws("token_count_source", "both")),
        ("tcs_bool", _fws("token_count_source", True)),
    )
    for label, mutate in bad_mutators:
        sp = build_case_spec(case_id=f"bad_{label}")
        mutate(sp)
        with pytest.raises(GateError) as exc:
            _load(f"bad_{label}", sp)
        assert exc.value.gate_code == G01_CASE_SPEC_INVALID and exc.value.exit_code == 10, label

    for label, workload in (
        ("scenario_mismatch", {"scenario": "other"}),
        ("extra_warmup", {"phases": [{"kind": "warmup", "request_count": 3}]}),
    ):
        sp = build_case_spec(case_id=label)
        sp["benchmark"]["formal_window_spec"].update(
            native_warmup_phase="replay.warmup", workload=workload
        )
        with pytest.raises(GateError) as exc:
            _load(label, sp)
        assert exc.value.gate_code == G01_CASE_SPEC_INVALID

    for label, lit in (("nan", "NaN"), ("inf", "Infinity"), ("ninf", "-Infinity")):
        sp = build_case_spec(case_id=f"bad_{label}")
        sp["acceptance_policy"]["sizing_abba_error_tolerance_pct"] = "__NF__"
        raw = json.dumps(sp).replace('"__NF__"', lit)
        with pytest.raises(GateError) as exc:
            _load(f"bad_{label}", sp, raw=raw)
        assert exc.value.gate_code == G01_CASE_SPEC_INVALID and exc.value.exit_code == 10, label


def test_l1_board_s3_recon_no_unmeasured_or_passed_guesses(tmp_path: Path) -> None:
    """Board S3 recon never promotes C* to selected_concurrency or abba.passed to abba_verified."""
    from rsi.board import server as board_srv

    rec = {
        "recommended_operating_point": {"concurrency_c_star": 16, "predicted_tok_s_per_unit": 90}
    }
    hm_sw = {
        "locked_operating_point": {"candidate_concurrency": 20, "selection_method": "narrow_sweep"}
    }
    cases = (
        ("rec_only", rec, None, None, (16, 0, False, False)),
        ("passed_only", rec, {"passed": True}, None, (16, 0, False, False)),
        (
            "cand_only",
            rec,
            {"passed": True, "abba_verified": False, "selected_concurrency": 16},
            None,
            (16, 16, False, False),
        ),
        (
            "confirmed",
            rec,
            {"passed": True, "abba_verified": True, "selected_concurrency": 24},
            None,
            (16, 24, True, False),
        ),
        ("locked_sw", rec, None, hm_sw, (16, 20, False, True)),
    )
    for label, sr, abba, hm, expected in cases:
        adir = tmp_path / label
        s3 = adir / "s3_bundle"
        s3.mkdir(parents=True)
        if sr is not None:
            (adir / "sizing_recommendation.json").write_text(json.dumps(sr), encoding="utf-8")
        if abba is not None:
            (s3 / "abba_verdict.json").write_text(json.dumps(abba), encoding="utf-8")
        if hm is not None:
            (s3 / "handoff_manifest.json").write_text(json.dumps(hm), encoding="utf-8")
        g = board_srv._build_s3_recon(adir)
        got = (
            g["recommended_concurrency"],
            g["selected_concurrency"],
            g["abba_verified"],
            g["sweep_triggered"],
        )
        assert got == expected, label
