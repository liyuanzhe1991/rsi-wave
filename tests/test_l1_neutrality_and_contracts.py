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

    detected = scan_neutrality_violations(dirty_repo)
    joined = "\n".join(detected)
    for expected_cat in (
        "cluster_hostname",
        "hardware_sku",
        "model_name",
        "inference_engine",
        "gpu_gate_bias_prefix",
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
                ("infinite_cache_reuse_upper_bound",),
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
