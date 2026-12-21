"""Layer 6 per-function unit tests for contracts, CLI, dual HTTP boards, KB, tools, and core modules.

Covers every public and internal core function across:
1. ``rsi/contracts.py``
2. ``rsi/__main__.py``
3. ``rsi/board/server.py``
4. ``rsi/kb.py``
5. ``tools/managed_cluster_exec.py``
6. ``tools/openai_accuracy_harness.py``
7. ``tools/replay_aiperf_trace.py``
8. ``tools/timeline_clean_pdl.py``
9. ``rsi/hooks_guard.py``
10. ``rsi/verifier.py``
11. ``rsi/wave_scheduler.py``
12. ``rsi/agent_runner.py``
13. ``rsi/daemon.py``
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import io
import json
import math
import os
import shlex
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from rsi import __main__ as cli
from rsi import agent_runner as AR
from rsi import contracts as C
from rsi import daemon, sizing
from rsi import hooks_guard as HG
from rsi import kb as kb_mod
from rsi import state_store as SS
from rsi import verifier as V
from rsi import wave_scheduler as WS
from rsi.board import server as board_srv
from rsi.paths import DEFAULT_SEAL_ROOT
from tests.conftest import (
    DEFAULT_BASE_COMMIT,
    DEFAULT_CAND_COMMIT,
    build_case_spec,
    build_loop_state,
    build_subset_lock,
    make_accuracy_records,
    write_formal_run_bundle,
    write_jsonl,
)
from tests.fake_cluster_harness import (
    FakeClusterHarness,
    read_json,
    read_jsonl,
    workload_inputs,
    write_s1_design,
    write_s3_trial,
)
from tools import managed_cluster_exec as mce
from tools import openai_accuracy_harness as oah
from tools import replay_aiperf_trace as rat
from tools import timeline_clean_pdl as tcp

# ---------------------------------------------------------------------------
# Shared local helpers
# ---------------------------------------------------------------------------


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _two_free_ports() -> tuple[int, int]:
    p1 = _free_port()
    p2 = _free_port()
    while p2 == p1:
        p2 = _free_port()
    return p1, p2


def _http_get(url: str) -> tuple[int, dict[str, str], bytes]:
    req = urllib.request.Request(url, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=5.0) as resp:
            hdrs = {k.lower(): v for k, v in resp.headers.items()}
            return int(resp.status), hdrs, resp.read()
    except urllib.error.HTTPError as exc:
        hdrs = {k.lower(): v for k, v in exc.headers.items()}
        return int(exc.code), hdrs, exc.read()


def _write_json(path: Path, payload: Any) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return path


def _build_clean_kb(kb_dir: Path) -> Path:
    """Create a rich, clean temporary KB directory covering all levels (P0, Q, L1, L2, rn)."""
    _write_json(
        kb_dir / "refnotes.json",
        {
            "refnotes": [
                {
                    "rn_id": "rn.meas.001",
                    "anchor": "Measured Prefix Reuse",
                    "status": "MEASURED_PASS",
                    "topics": ["kvcache.prefix_reuse"],
                    "traits": ["workload:multi_turn"],
                    "summary": "Measured radix prefix hit rate.",
                },
                {
                    "rn_id": "rn.est.002",
                    "anchor": "Estimated Overlap Note",
                    "status": "ESTIMATED",
                    "topics": [],
                    "requires_traits": ["comm:overlap"],
                    "summary": "Theoretical overlap note.",
                },
            ]
        },
    )
    _write_json(
        kb_dir / "principles.json",
        {
            "principles": [
                {
                    "id": "P0.roofline",
                    "name": "Memory Bandwidth Roofline",
                    "law": "Decode throughput is bounded by memory bandwidth divided by active bytes.",
                    "topics": ["kvcache.prefix_reuse"],
                }
            ]
        },
    )
    _write_json(
        kb_dir / "problems.json",
        {
            "categories": [
                {
                    "category": "kvcache",
                    "problems": [
                        {
                            "id": "Q.kv.thrash",
                            "title": "KV Cache Thrashing",
                            "symptoms": ["High prefix eviction under concurrent bursts"],
                        }
                    ],
                }
            ]
        },
    )
    _write_json(
        kb_dir / "domains" / "kvcache.json",
        {
            "id": "kvcache",
            "title": "KV Cache Management",
            "owner_role": "worker",
            "mission": "Maximize KV reuse and minimize redundant prefill.",
            "routing_rules": [
                {
                    "when": "multi_turn_prefill_bound",
                    "traits_all": ["workload:multi_turn"],
                    "traits_any": ["bottleneck:prefill", "bottleneck:ttft"],
                    "then_topics": ["kvcache.prefix_reuse"],
                    "first_methods": ["legacy.radix.v1"],
                },
                {
                    "when": "unmatched_rule",
                    "traits_all": ["nonexistent:trait"],
                    "then_topics": ["kvcache.prefix_reuse"],
                },
            ],
        },
    )
    _write_json(
        kb_dir / "topics" / "kvcache.prefix_reuse.json",
        {
            "id": "kvcache.prefix_reuse",
            "domain": "kvcache",
            "owner_role": "worker",
            "title": "Prefix Cache Reuse",
            "summary": "Block-aligned radix tree reuse for shared prompts.",
            "requires_traits": ["workload:multi_turn"],
            "methods": [
                {
                    "id": "kvcache.radix_align",
                    "title": "Radix Block Alignment",
                    "summary": "Align prompt chunks to KV block boundaries for prefix hit reuse.",
                    "requires_traits": ["workload:multi_turn", "bottleneck:prefill", "radix_ready"],
                    "evidence_tier": "verified",
                    "refnotes": ["rn.meas.001"],
                    "aliases": ["legacy.radix.v2"],
                    "merged_from": ["legacy.radix.v1"],
                },
                {
                    "id": "kvcache.pin_system",
                    "title": "Pin System Prefix Blocks",
                    "summary": "Pin hot system prompt blocks against LRU eviction.",
                    "requires_traits": ["workload:multi_turn", "bottleneck:ttft"],
                    "evidence_tier": "supported",
                    "evidence": "Observed 18% TTFT reduction on long system prompts.",
                },
                {
                    "id": "kvcache.orphan_method",
                    "topic": "kvcache.other_topic",
                    "title": "Orphan Topic Method",
                    "summary": "Method under a topic not listed in domain topics.",
                    "requires_traits": ["workload:single_turn"],
                    "evidence_tier": "theory",
                    "validation_plan": "Run microbenchmark on synthetic single-turn workload.",
                },
            ],
        },
    )
    return kb_dir


def _init_sealed_case(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    *,
    case_id: str = "case_cli_unit",
) -> tuple[Path, Path, Path, str]:
    """Initialize a real sealed case via `cli.main(['init', ...])` in `tmp_path`."""
    repo = tmp_path / "repo"
    (repo / "cases").mkdir(parents=True, exist_ok=True)
    seal = tmp_path / "seals"
    seal.mkdir(parents=True, mode=0o700, exist_ok=True)
    seed_path = tmp_path / "seed_spec.json"
    spec = build_case_spec(case_id=case_id)
    spec["target"]["allowed_nodes"] = ["node-a", "node-b"]
    _write_json(seed_path, spec)

    monkeypatch.setenv("RSI_REPO_ROOT", str(repo))
    monkeypatch.setenv("RSI_SEAL_ROOT", str(seal))
    monkeypatch.delenv(C.ENV_ROLE, raising=False)

    rc = cli.main(["init", case_id, "--spec", str(seed_path)])
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["ok"] is True
    assert out["command"] == "init"
    cdir = repo / "cases" / case_id
    return repo, seal, cdir, str(out["data"]["case_instance_id"])


# ===========================================================================
# 1. rsi/contracts.py
# ===========================================================================


class TestContractsUnit:
    @pytest.mark.parametrize("gate_code,expected_rc", list(C.GATE_EXIT_CODES.items()))
    def test_gate_error_valid_codes_and_exit_codes(self, gate_code: str, expected_rc: int) -> None:
        err = C.GateError(gate_code, "boom detail", data={"k": 1})
        assert err.gate_code == gate_code
        assert err.detail == "boom detail"
        assert err.data == {"k": 1}
        assert err.exit_code == expected_rc
        assert str(err) == f"[{gate_code}] boom detail"

        err_default = C.GateError(gate_code, "no extra")
        assert err_default.data == {}

    def test_gate_error_unknown_code_raises_value_error(self) -> None:
        with pytest.raises(ValueError, match="Unknown gate_code"):
            C.GateError("G99_NOT_A_GATE", "invalid")

    def test_adapter_schema_error(self) -> None:
        err = C.AdapterSchemaError(C.SCHEMA_UNIT_MISSING, "missing ttft unit")
        assert isinstance(err, ValueError)
        assert err.code == C.SCHEMA_UNIT_MISSING
        assert err.detail == "missing ttft unit"
        assert str(err) == f"[{C.SCHEMA_UNIT_MISSING}] missing ttft unit"

    def test_serialize_nested_paths_tuples_dicts_and_primitives(self) -> None:
        nested = {
            "p": Path("/tmp/a/b"),
            "tup": (Path("rel/x"), [1, {"inner": Path("/var/log/z")}]),
            "prim": [42, 3.5, True, None, "ok"],
        }
        out = C._serialize(nested)
        assert out == {
            "p": "/tmp/a/b",
            "tup": ["rel/x", [1, {"inner": "/var/log/z"}]],
            "prim": [42, 3.5, True, None, "ok"],
        }
        assert isinstance(out["tup"], list)
        # Ensure JSON serializable without custom encoder.
        assert json.loads(json.dumps(out)) == out

    def test_all_serializable_mixin_dataclasses_to_dict(self, tmp_path: Path) -> None:
        wt = tmp_path / "wt_t1"
        bundle = tmp_path / "bundle"
        instances: list[C.SerializableMixin] = [
            C.GuardDecision(allowed=False, gate_code=C.G05_PROTECTED_FILE_WRITE, message="denied"),
            C.SessionResult(
                session_id="s1",
                status="COMPLETED",
                exit_code=0,
                tool_calls_count=7,
                artifacts_ready=True,
                duration_s=1.25,
            ),
            C.NodePool(
                pool_id="p0",
                task_id="t1",
                nodes=["n0", "n1"],
                devices_per_node=8,
                topology_tags=["rdma"],
            ),
            C.LeaseState(
                task_id="t1",
                nodes=["n0"],
                run_tag="rt1",
                started_ts=10.0,
                last_heartbeat_ts=11.0,
                worktree=wt,
                pid=1234,
            ),
            C.CleanupReceipt(
                logs_pulled=True,
                clean_nodes=["n0"],
                newly_quarantined=["n1"],
                gate_code=C.G12_POSTRUN_DEVICE_NOT_IDLE,
            ),
            C.WaveReport(
                succeeded=["t1"],
                failed=["t2"],
                timed_out=["t3"],
                quarantined=["n1"],
                counter_evidences=[{"path": wt, "tuple_val": (1, Path("x"))}],
            ),
            C.ActivationProofResult(
                activated=True,
                gate_code=None,
                observed_value=12,
                matched_fallbacks=[],
                reason=None,
            ),
            C.AccuracyGateResult(
                passed=True,
                base_acc=0.9,
                cand_acc=0.91,
                long_ctx_net_loss=0,
                zlib_new_rep=0,
                zlib_total_ratio=0.0,
                natural_tau=2.4,
            ),
            C.BundleVerificationResult(
                passed=True,
                commit_c=DEFAULT_CAND_COMMIT,
                physical_device_count=16,
                metrics={"tok_s_per_unit": 120.5},
            ),
            C.NormalizedBenchExport(
                tool_version="0.13.0",
                raw_sha256="c" * 64,
                duration_s=600.0,
                concurrency=16,
                warmup_request_count=0,
                submission_valid=True,
                is_complete=True,
                was_cancelled=False,
                cancelled_request_count=0,
                in_flight_at_exit=0,
                total_tok_s=1600.0,
                tok_s_per_unit=100.0,
                ttft_ms=200.0,
                tpot_ms=12.0,
                itl_ms=11.0,
                error_rate=0.0,
                client_bottleneck_suspected=False,
                unit_map={"ttft_ms": "ms"},
            ),
            C.S1Outcome(
                y0_status=C.Y0_RUNNABLE,
                y0_record_path=bundle / "y0.json",
                frozen_base_path=bundle / "frozen.jsonl",
            ),
            C.S2Outcome(
                wave_manifest_path=bundle / "wave_manifest.json",
                approved_task_ids=["t1"],
                shelved_count=1,
            ),
            C.S3Outcome(
                ok=True,
                s3_bundle_dir=bundle,
                commit_c=DEFAULT_CAND_COMMIT,
                locked_operating_point={"concurrency": 16},
                failure_receipt_path=None,
            ),
            C.FormalOutcome(
                ledger_entry_sha256="d" * 64,
                audit_verdict="PASS",
                best_champion_updated=True,
                frozen_base_newly_locked=False,
            ),
            C.DaemonExitStatus(
                reason="user_stop",
                final_stage=C.S2_OPTIMIZE,
                current_round=3,
                best_champion={"commit": DEFAULT_BASE_COMMIT},
                working_trunk={"commit": DEFAULT_CAND_COMMIT},
            ),
        ]
        for obj in instances:
            d = obj.to_dict()
            assert isinstance(d, dict)
            # Round-trip JSON proves no Path objects remain.
            assert json.loads(json.dumps(d)) == d

        lease_dict = instances[3].to_dict()
        assert lease_dict["worktree"] == str(wt)
        wave_dict = instances[5].to_dict()
        assert wave_dict["counter_evidences"] == [{"path": str(wt), "tuple_val": [1, "x"]}]
        s1_dict = instances[10].to_dict()
        assert s1_dict["y0_record_path"] == str(bundle / "y0.json")

    def test_run_managed_proc_and_terminate_process_group(self, tmp_path: Path) -> None:
        async def _run() -> None:
            out_ok = tmp_path / "ok.stdout"
            err_ok = tmp_path / "ok.stderr"
            rc, timed_out = await C.run_managed_proc(
                [
                    sys.executable,
                    "-c",
                    "import sys; print('hi_out'); print('hi_err', file=sys.stderr)",
                ],
                cwd=tmp_path,
                stdout_path=out_ok,
                stderr_path=err_ok,
                timeout_s=5.0,
            )
            assert (rc, timed_out) == (0, False)
            assert out_ok.read_text("utf-8").strip() == "hi_out"
            assert err_ok.read_text("utf-8").strip() == "hi_err"

            # A child ignoring SIGTERM must not outlive the CLI that started it.
            pid_file = tmp_path / "managed_child.pid"
            rc_to, was_to = await C.run_managed_proc(
                ["bash", "-c", f"(trap '' TERM; exec sleep 10) & echo $! > {pid_file}; wait"],
                stdout_path=tmp_path / "to.stdout",
                stderr_path=tmp_path / "to.stderr",
                timeout_s=0.2,
            )
            assert was_to is True
            assert rc_to != 0
            child_pid = int(pid_file.read_text("utf-8").strip())
            deadline = time.monotonic() + 1.0
            alive = True
            while time.monotonic() < deadline:
                try:
                    os.kill(child_pid, 0)
                except ProcessLookupError:
                    alive = False
                    break
                await asyncio.sleep(0.02)
            assert alive is False

            # Direct _terminate_process_group SIGKILL escalation when SIGTERM is ignored
            proc = await asyncio.create_subprocess_exec(
                "bash",
                "-c",
                "trap '' TERM; sleep 30",
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
                start_new_session=True,
            )
            await asyncio.sleep(0.05)
            await C._terminate_process_group(proc, grace_s=0.05)
            assert proc.returncode is not None
            # Already-exited process is a clean no-op
            await C._terminate_process_group(proc, grace_s=0.05)

            # CancelledError triggers cleanup and re-raises
            task = asyncio.create_task(
                C.run_managed_proc(
                    ["bash", "-c", "sleep 30"],
                    stdout_path=tmp_path / "can.stdout",
                    stderr_path=tmp_path / "can.stderr",
                )
            )
            await asyncio.sleep(0.05)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        asyncio.run(_run())


# ===========================================================================
# 2. rsi/__main__.py
# ===========================================================================


class TestCliMainUnit:
    def test_helpers_repo_seal_forbid_emit_open_load(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        # _repo_root with and without RSI_REPO_ROOT
        monkeypatch.setenv("RSI_REPO_ROOT", str(tmp_path / "custom_repo"))
        assert cli._repo_root() == (tmp_path / "custom_repo").resolve(strict=False)
        monkeypatch.delenv("RSI_REPO_ROOT")
        assert cli._repo_root().is_dir()

        # _seal_root with and without RSI_SEAL_ROOT
        monkeypatch.setenv("RSI_SEAL_ROOT", str(tmp_path / "custom_seal"))
        assert cli._seal_root() == tmp_path / "custom_seal"
        monkeypatch.delenv("RSI_SEAL_ROOT")
        assert cli._seal_root() == DEFAULT_SEAL_ROOT

        # _forbid_subagent
        monkeypatch.delenv(C.ENV_ROLE, raising=False)
        cli._forbid_subagent("init", C.G05_PROTECTED_FILE_WRITE)
        monkeypatch.setenv(C.ENV_ROLE, C.ROLE_WORKER)
        with pytest.raises(C.GateError) as exc_info:
            cli._forbid_subagent("init", C.G05_PROTECTED_FILE_WRITE)
        assert exc_info.value.gate_code == C.G05_PROTECTED_FILE_WRITE
        assert exc_info.value.data == {"actor_role": C.ROLE_WORKER}
        monkeypatch.delenv(C.ENV_ROLE)

        # _emit
        rc = cli._emit("demo", {"x": 1}, "done", ok=False, gate=C.G01_CASE_SPEC_INVALID, rc=10)
        assert rc == 10
        emitted = json.loads(capsys.readouterr().out)
        assert emitted == {
            "ok": False,
            "command": "demo",
            "gate_code": C.G01_CASE_SPEC_INVALID,
            "data": {"x": 1},
            "message": "done",
        }

        # _open_case validation
        monkeypatch.setenv("RSI_REPO_ROOT", str(tmp_path))
        with pytest.raises(ValueError, match="Invalid case_id"):
            cli._open_case("../escape")
        with pytest.raises(ValueError, match="Case not found"):
            cli._open_case("missing_case", must_exist=True)
        cid, rroot, cdir = cli._open_case("valid_case-1", must_exist=False)
        assert (cid, rroot, cdir) == (
            "valid_case-1",
            tmp_path.resolve(),
            tmp_path.resolve() / "cases" / "valid_case-1",
        )

        # _load_loop_and_instance error & fallback branches
        cdir.mkdir(parents=True)
        with pytest.raises(FileNotFoundError):
            cli._load_loop_and_instance(cdir)
        _write_json(cdir / "loop_state.json", ["not", "a", "dict"])
        with pytest.raises(C.GateError) as g02_exc:
            cli._load_loop_and_instance(cdir)
        assert g02_exc.value.gate_code == C.G02_CONTRACT_TAMPER_BLOCKED

        # Fallback to case_spec.json when loop_state omits case_instance_id
        _write_json(cdir / "loop_state.json", {"stage": C.S1_PREPARE})
        spec = build_case_spec(case_id="valid_case-1", case_instance_id="inst-fallback-99")
        _write_json(cdir / "case_spec.json", spec)
        ls, inst = cli._load_loop_and_instance(cdir)
        assert inst == "inst-fallback-99"
        assert ls["stage"] == C.S1_PREPARE

        # Missing in both loop_state and case_spec -> G01
        spec_no_inst = dict(spec)
        spec_no_inst.pop("case_instance_id")
        _write_json(cdir / "case_spec.json", spec_no_inst)
        with pytest.raises(C.GateError) as g01_exc:
            cli._load_loop_and_instance(cdir)
        assert g01_exc.value.gate_code == C.G01_CASE_SPEC_INVALID

    def test_cmd_init_schema_normal_and_error_guards(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        # --schema
        assert cli.main(["init", "--schema"]) == 0
        schema = json.loads(capsys.readouterr().out)
        assert schema["title"] == "rsi.case_spec.v1"
        assert schema["properties"]["framework_version"]["const"] == "v3"
        assert "physical_device_count" in schema["properties"]["target"]["required"]

        # missing args -> ValueError -> rc=2
        assert cli.main(["init"]) == 2
        assert json.loads(capsys.readouterr().out)["ok"] is False

        repo = tmp_path / "repo"
        (repo / "cases").mkdir(parents=True)
        seal = tmp_path / "seals"
        seal.mkdir(mode=0o700)
        seed = _write_json(tmp_path / "seed.json", build_case_spec(case_id="c_init"))
        monkeypatch.setenv("RSI_REPO_ROOT", str(repo))
        monkeypatch.setenv("RSI_SEAL_ROOT", str(seal))

        # subagent blocked -> G05 (rc=12)
        monkeypatch.setenv(C.ENV_ROLE, C.ROLE_WORKER)
        assert cli.main(["init", "c_init", "--spec", str(seed)]) == 12
        blocked = json.loads(capsys.readouterr().out)
        assert blocked["gate_code"] == C.G05_PROTECTED_FILE_WRITE
        monkeypatch.delenv(C.ENV_ROLE)

        # missing seed file -> G01 (rc=10)
        assert cli.main(["init", "c_init", "--spec", str(tmp_path / "nope.json")]) == 10
        assert json.loads(capsys.readouterr().out)["gate_code"] == C.G01_CASE_SPEC_INVALID

        # symlink case dir -> G04 (rc=12)
        sym_target = tmp_path / "outside"
        sym_target.mkdir()
        (repo / "cases" / "c_sym").symlink_to(sym_target)
        assert cli.main(["init", "c_sym", "--spec", str(seed)]) == 12
        assert json.loads(capsys.readouterr().out)["gate_code"] == C.G04_PATH_BOUNDS_OR_SYMLINK

        # normal init
        assert cli.main(["init", "c_init", "--spec", str(seed)]) == 0
        doc = json.loads(capsys.readouterr().out)
        assert doc["ok"] is True
        assert doc["data"]["stage"] == C.S1_PREPARE
        assert len(doc["data"]["seal_hmac_prefix"]) == 16
        assert (repo / "cases" / "c_init" / "board_state.json").is_file()
        assert (repo / "cases" / "c_init" / "case_spec.json").is_file()

    def test_cmd_run_daemon_subagent_block_and_normal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        repo, seal, cdir, _ = _init_sealed_case(tmp_path, monkeypatch, capsys, case_id="c_daemon")

        # subagent blocked -> G10 (rc=12)
        monkeypatch.setenv(C.ENV_ROLE, C.ROLE_E2E)
        assert cli.main(["run-daemon", "--case", "c_daemon"]) == 12
        assert json.loads(capsys.readouterr().out)["gate_code"] == C.G10_SUBAGENT_NESTING_BLOCKED
        monkeypatch.delenv(C.ENV_ROLE)

        # normal invocation passes resolved (cdir, repo, seal) into run_case_daemon
        captured: dict[str, Any] = {}

        async def _fake_run_case_daemon(cd: Path, rr: Path, sr: Path) -> C.DaemonExitStatus:
            captured["args"] = (cd, rr, sr)
            return C.DaemonExitStatus(
                reason="stopped_by_user",
                final_stage=C.S2_OPTIMIZE,
                current_round=2,
                best_champion={"commit": DEFAULT_BASE_COMMIT, "tok_s_per_unit": 105.0},
                working_trunk={"commit": DEFAULT_CAND_COMMIT, "tok_s_per_unit": 112.0},
            )

        from rsi import daemon as daemon_mod

        monkeypatch.setattr(daemon_mod, "run_case_daemon", _fake_run_case_daemon)
        rc = cli.main(["run-daemon", "--case", "c_daemon"])
        assert rc == 0
        doc = json.loads(capsys.readouterr().out)
        assert doc["ok"] is True
        assert doc["gate_code"] == C.G03_CASE_STOPPED_BY_USER
        assert doc["data"]["stopped_stage"] == C.S2_OPTIMIZE
        assert doc["data"]["current_round"] == 2
        assert captured["args"] == (cdir.resolve(), repo.resolve(), seal)

    def test_cmd_stop_and_resume_lifecycle_and_tamper_detection(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        _, seal, cdir, inst = _init_sealed_case(tmp_path, monkeypatch, capsys, case_id="c_sr")

        # stop blocked for subagent -> G05
        monkeypatch.setenv(C.ENV_ROLE, C.ROLE_WORKER)
        assert cli.main(["stop", "--case", "c_sr", "--reason", "nope"]) == 12
        assert json.loads(capsys.readouterr().out)["gate_code"] == C.G05_PROTECTED_FILE_WRITE
        monkeypatch.delenv(C.ENV_ROLE)

        # empty whitespace reason -> rc=2
        assert cli.main(["stop", "--case", "c_sr", "--reason", "   "]) == 2
        assert json.loads(capsys.readouterr().out)["ok"] is False

        # seed quarantined_nodes and seal so resume can clear it
        ls_raw = json.loads((cdir / "loop_state.json").read_text("utf-8"))
        ls_raw["quarantined_nodes"] = ["node-b"]
        SS.atomic_write_json(cdir / "loop_state.json", ls_raw)
        SS.seal_case(cdir, seal, inst)

        # normal stop
        assert cli.main(["stop", "--case", "c_sr", "--reason", "maintenance window"]) == 0
        stop_doc = json.loads(capsys.readouterr().out)
        assert stop_doc["ok"] is True
        assert stop_doc["gate_code"] == C.G03_CASE_STOPPED_BY_USER
        stop_state = json.loads((cdir / "stop_state.json").read_text("utf-8"))
        assert stop_state["stopped"] is True
        assert stop_state["reason"] == "maintenance window"
        assert json.loads((cdir / "loop_state.json").read_text("utf-8"))["stopped_by_user"] is True
        SS.verify_hmac_seal(cdir, seal, inst)

        # resume blocked for subagent -> G10
        monkeypatch.setenv(C.ENV_ROLE, C.ROLE_ARCHITECT)
        assert cli.main(["resume", "--case", "c_sr"]) == 12
        assert json.loads(capsys.readouterr().out)["gate_code"] == C.G10_SUBAGENT_NESTING_BLOCKED
        monkeypatch.delenv(C.ENV_ROLE)

        # normal resume with reconcile_interrupted_formal_run returning dict action
        from rsi import daemon as daemon_mod

        monkeypatch.setattr(
            daemon_mod,
            "reconcile_interrupted_formal_run",
            lambda _cd, _rr, _sr: {"action": "CLEANED_STALE_RUN"},
        )
        assert cli.main(["resume", "--case", "c_sr"]) == 0
        res_doc = json.loads(capsys.readouterr().out)
        assert res_doc["ok"] is True
        assert res_doc["data"]["reconcile_action"] == "CLEANED_STALE_RUN"
        assert res_doc["data"]["ready_for_daemon"] is True
        resumed_stop = json.loads((cdir / "stop_state.json").read_text("utf-8"))
        assert resumed_stop["stopped"] is False
        assert "resumed_at" in resumed_stop
        resumed_ls = json.loads((cdir / "loop_state.json").read_text("utf-8"))
        assert resumed_ls["stopped_by_user"] is False
        # resume MUST preserve quarantined_nodes until daemon reprobes all devices clean!
        assert resumed_ls["quarantined_nodes"] == ["node-b"]
        SS.verify_hmac_seal(cdir, seal, inst)

        # tamper loop_state.json -> resume fails with G02 (rc=10)
        (cdir / "loop_state.json").write_text('{"tampered": true}\n', encoding="utf-8")
        assert cli.main(["resume", "--case", "c_sr"]) == 10
        assert json.loads(capsys.readouterr().out)["gate_code"] == C.G02_CONTRACT_TAMPER_BLOCKED

    def test_cmd_arch_note_role_isolation_and_read_write(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        _, _, cdir, _ = _init_sealed_case(tmp_path, monkeypatch, capsys, case_id="c_arch")
        note_src = cdir / "draft_note.md"
        note_text = "# Architect Ledger\n- Prioritize KV prefix alignment.\n"
        note_src.write_text(note_text, encoding="utf-8")

        # Non-architect rejected with G07 on both read and write
        monkeypatch.setenv(C.ENV_ROLE, C.ROLE_WORKER)
        assert cli.main(["arch-note", "--case", "c_arch", "--read"]) == 12
        assert json.loads(capsys.readouterr().out)["gate_code"] == C.G07_ARCH_NOTE_ISOLATION
        assert cli.main(["arch-note", "--case", "c_arch", "--write", str(note_src)]) == 12
        assert json.loads(capsys.readouterr().out)["gate_code"] == C.G07_ARCH_NOTE_ISOLATION

        # Architect write + read round-trip
        monkeypatch.setenv(C.ENV_ROLE, C.ROLE_ARCHITECT)
        assert cli.main(["arch-note", "--case", "c_arch", "--write", str(note_src)]) == 0
        wdoc = json.loads(capsys.readouterr().out)
        assert wdoc["ok"] is True
        assert wdoc["data"]["bytes_written"] == len(note_text.encode("utf-8"))
        assert wdoc["data"]["sha256"] == hashlib.sha256(note_text.encode("utf-8")).hexdigest()

        assert cli.main(["arch-note", "--case", "c_arch", "--read"]) == 0
        assert capsys.readouterr().out == note_text

    def test_cmd_kb_all_subcommands_and_role_permissions(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        repo = tmp_path / "kb_repo"
        kb_dir = _build_clean_kb(repo / "kb" / "data")
        monkeypatch.setenv("RSI_REPO_ROOT", str(repo))
        monkeypatch.delenv(C.ENV_ROLE, raising=False)

        # index read-only
        assert cli.main(["kb", "index"]) == 0
        idx_ro = json.loads(capsys.readouterr().out)
        assert idx_ro["ok"] is True
        assert idx_ro["data"]["schema_version"] == "rsi.kb_index.v2"
        assert not (kb_dir / "index.json").exists()

        # index --write blocked for worker -> G05
        monkeypatch.setenv(C.ENV_ROLE, C.ROLE_WORKER)
        assert cli.main(["kb", "index", "--write"]) == 12
        assert json.loads(capsys.readouterr().out)["gate_code"] == C.G05_PROTECTED_FILE_WRITE

        # index --write permitted for io_scribe
        monkeypatch.setenv(C.ENV_ROLE, C.ROLE_IO_SCRIBE)
        assert cli.main(["kb", "index", "--write"]) == 0
        idx_wr = json.loads(capsys.readouterr().out)
        assert idx_wr["ok"] is True
        assert (kb_dir / "index.json").is_file()
        monkeypatch.delenv(C.ENV_ROLE)

        # find
        assert cli.main(["kb", "find", "radix", "--domain", "kvcache", "--lvl", "L2"]) == 0
        fdoc = json.loads(capsys.readouterr().out)
        assert fdoc["data"]["count"] == 1
        assert fdoc["data"]["entries"][0]["id"] == "kvcache.radix_align"

        # route
        assert cli.main(["kb", "route", "--traits", "workload:multi_turn,bottleneck:prefill"]) == 0
        rdoc = json.loads(capsys.readouterr().out)
        assert "kvcache.radix_align" in rdoc["data"]["entry_ids"]

        # show existing alias & missing entry
        assert cli.main(["kb", "show", "legacy.radix.v1", "--page", "1"]) == 0
        sdoc = json.loads(capsys.readouterr().out)
        assert sdoc["data"]["canonical_id"] == "kvcache.radix_align"
        assert sdoc["data"]["aliased_from"] == "legacy.radix.v1"

        assert cli.main(["kb", "show", "nonexistent.id"]) == 1
        s_miss = json.loads(capsys.readouterr().out)
        assert s_miss["ok"] is False

        # lint pass then fail
        assert cli.main(["kb", "lint"]) == 0
        assert json.loads(capsys.readouterr().out)["data"]["passed"] is True

        _write_json(kb_dir / "topics" / "bad.json", {"id": "bad.t", "methods": [{"id": "bad.m"}]})
        assert cli.main(["kb", "lint"]) == 1
        ldoc = json.loads(capsys.readouterr().out)
        assert ldoc["ok"] is False
        assert ldoc["data"]["passed"] is False
        assert ldoc["data"]["errors"]

        # unknown subcommand directly on _cmd_kb -> ValueError
        with pytest.raises(ValueError, match="Unknown kb subcommand"):
            cli._cmd_kb(argparse.Namespace(kb_subcmd="bogus"))

    def test_cmd_verify_bundle_schema_and_three_modes(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        # --schema all modes & single mode
        assert cli.main(["verify-bundle", "--schema"]) == 0
        all_schemas = json.loads(capsys.readouterr().out)
        assert {"module_bench", "s3_gate", "formal_e2e"}.issubset(all_schemas.keys())
        if hasattr(C, "DELIVERABLE_SCHEMAS"):
            assert "deliverables" in all_schemas
            assert "worker_result.json" in all_schemas["deliverables"]

        assert cli.main(["verify-bundle", "--schema", "--mode", "formal_e2e"]) == 0
        fe_schema = json.loads(capsys.readouterr().out)
        assert "pre_score_cache_zero.json" in fe_schema["required_files"]

        # missing required args -> rc=2
        assert cli.main(["verify-bundle", "--mode", "formal_e2e"]) == 2
        assert json.loads(capsys.readouterr().out)["ok"] is False

        _, seal, cdir, inst = _init_sealed_case(tmp_path, monkeypatch, capsys, case_id="c_vb")

        # Seed small subset_lock and frozen_base for module_bench + s3_gate accuracy checks
        lock = build_subset_lock(full_count=8, min_count=4, long_ctx_count=2)
        _write_json(cdir / "accuracy_subset_lock.json", lock)
        base_recs = make_accuracy_records(lock)
        write_jsonl(cdir / "accuracy" / "frozen_base.jsonl", base_recs)

        # 1) module_bench pass & fail
        mb_dir = cdir / "rounds" / "r1" / "attempt_1" / "module_runs" / "t1"
        (mb_dir / "engine_logs").mkdir(parents=True)
        (mb_dir / "engine_logs" / "engine.log").write_text(
            "ACTIVATED_KERNEL_FAST=1\n", encoding="utf-8"
        )
        _write_json(mb_dir / "launch_delta.json", {"flags": ["--fast-path"]})
        _write_json(
            mb_dir / "worker_result.json",
            {
                "task_id": "t1",
                "result_commit_sha": DEFAULT_CAND_COMMIT,
                "status": "PASS",
                "activation_verified": True,
                "activation_proof": {
                    "proof_type": "log_marker",
                    "locator": "engine_logs/engine.log::ACTIVATED_KERNEL_FAST=1",
                    "expected_predicate": ">= 1",
                    "forbidden_fallbacks": ["FALLBACK_TRIGGERED"],
                },
            },
        )
        write_jsonl(
            mb_dir / "accuracy_min.jsonl",
            make_accuracy_records(lock, question_ids=lock["min_question_ids"]),
        )
        assert (
            cli.main(
                ["verify-bundle", "--case", "c_vb", "--mode", "module_bench", "--dir", str(mb_dir)]
            )
            == 0
        )
        mb_out = json.loads(capsys.readouterr().out)
        assert mb_out["ok"] is True
        assert mb_out["data"]["activation_verified"] is True
        assert mb_out["data"]["accuracy_passed"] is True

        # Inject forbidden fallback -> module_bench fails with G13
        (mb_dir / "engine_logs" / "engine.log").write_text(
            "ACTIVATED_KERNEL_FAST=1\nFALLBACK_TRIGGERED\n", encoding="utf-8"
        )
        assert (
            cli.main(
                ["verify-bundle", "--case", "c_vb", "--mode", "module_bench", "--dir", str(mb_dir)]
            )
            == 13
        )
        mb_fail = json.loads(capsys.readouterr().out)
        assert mb_fail["ok"] is False
        assert mb_fail["gate_code"] == C.G13_ACTIVATION_PROOF_UNMET

        # 2) s3_gate pass & fail (real aiperf trials via write_s3_trial, no hand-filled verdict bypass)
        vb_pool = {"tp": 8, "dp": 2}
        (mb_dir / "engine_logs" / "engine.log").write_text(
            "ACTIVATED_KERNEL_FAST=1\n", encoding="utf-8"
        )
        ls_vb = json.loads((cdir / "loop_state.json").read_text("utf-8"))
        ls_vb["working_trunk"] = {
            "commit": DEFAULT_BASE_COMMIT,
            "bundle_path": "y0_bundle",
            "operating_point": {"candidate_concurrency": 16, "pool_config": vb_pool},
            "tok_s_per_unit": 100.0,
        }
        SS.atomic_write_json(cdir / "loop_state.json", ls_vb)
        SS.seal_case(cdir, seal, inst)

        att1_dir = cdir / "rounds" / "r1" / "attempt_1"
        _write_json(
            att1_dir / "wave_manifest.json",
            {
                "case_id": "c_vb",
                "round": 1,
                "attempt": 1,
                "s2_mode": C.S2_MODE_DEV_OPT,
                "round_intent": C.INTENT_PERF_OPT,
                "base_trunk": {"commit": DEFAULT_BASE_COMMIT},
                "tasks": [
                    {
                        "task_id": "t1",
                        "role": "worker",
                        "status": "APPROVED_FOR_S3",
                        "node_count_requested": 1,
                        "pixelwise_exact": False,
                        "activation_proof": {
                            "proof_type": "log_marker",
                            "locator": "engine_logs/engine.log::ACTIVATED_KERNEL_FAST=1",
                            "expected_predicate": ">= 1",
                            "forbidden_fallbacks": ["FALLBACK_TRIGGERED"],
                        },
                    }
                ],
            },
        )
        _write_json(
            att1_dir / "sizing_recommendation.json",
            {
                "recommended_operating_point": {
                    "concurrency_c_star": 16,
                    "predicted_tok_s_per_unit": 120.0,
                    "pool_config": vb_pool,
                },
                "narrow_sweep_grid": [8, 16],
            },
        )
        s3_dir = att1_dir / "s3_bundle"
        (s3_dir / "engine_logs").mkdir(parents=True)
        (s3_dir / "engine_logs" / "engine.log").write_text(
            "ACTIVATED_KERNEL_FAST=1\n", encoding="utf-8"
        )
        eng_sh = s3_dir / "engine_launch.sh"
        cli_sh = s3_dir / "client_bench.sh"
        eng_sh.write_text("#!/bin/sh\necho engine\n", encoding="utf-8")
        cli_sh.write_text("#!/bin/sh\necho client\n", encoding="utf-8")
        _write_json(
            s3_dir / "handoff_manifest.json",
            {
                "schema_version": "rsi.handoff_manifest.v1",
                "commit_sha": DEFAULT_CAND_COMMIT,
                "merged_task_ids": ["t1"],
                "sha256_checksums": {
                    "engine_launch.sh": SS._sha256_file(eng_sh),
                    "client_bench.sh": SS._sha256_file(cli_sh),
                },
                "locked_operating_point": {
                    "candidate_concurrency": 16,
                    "pool_config": vb_pool,
                    "selection_method": "abba_direct",
                },
            },
        )
        s3_trials = [
            write_s3_trial(
                s3_dir,
                arm=arm,
                run_id=rid,
                commit_sha=sha,
                concurrency=16,
                pool_config=vb_pool,
                physical_device_count=16,
                tok_s_per_unit=tps,
                ttft_ms=200.0,
                tpot_ms=14.0,
                duration_s=120.0,
                scenario="long_context_chat",
            )
            for arm, rid, sha, tps in (
                ("B", "vb_b1", DEFAULT_CAND_COMMIT, 122.0),
                ("B", "vb_b2", DEFAULT_CAND_COMMIT, 122.0),
            )
        ]
        real_verdict = {
            "schema_version": "rsi.abba_verdict.v1",
            "trials": s3_trials,
            "passed": True,
            "abba_verified": False,
            "selection_method": "abba_direct",
            "concurrency": 16,
            "selected_concurrency": 16,
            "measured_tok_s_per_unit": 122.0,
            "observed_at_c_star_tok_s_per_unit": 122.0,
            "signed_error_pct": round((122.0 - 120.0) / 120.0 * 100.0, 4),
            "pool_config": vb_pool,
            "metrics": {"ttft_ms": 200.0, "tpot_ms": 14.0, "error_rate": 0.0},
        }
        _write_json(s3_dir / "abba_verdict.json", real_verdict)
        write_jsonl(s3_dir / "full_accuracy.jsonl", make_accuracy_records(lock))
        assert (
            cli.main(["verify-bundle", "--case", "c_vb", "--mode", "s3_gate", "--dir", str(s3_dir)])
            == 0
        )
        s3_out = json.loads(capsys.readouterr().out)
        assert s3_out["ok"] is True
        assert s3_out["data"]["commit_c"] == DEFAULT_CAND_COMMIT

        # Hand-filled verdict without real `trials` MUST fail s3_gate with G15 (rc=13)
        _write_json(
            s3_dir / "abba_verdict.json",
            {
                "passed": True,
                "abba_verified": True,
                "selection_method": "abba_direct",
                "concurrency": 16,
                "selected_concurrency": 16,
                "measured_tok_s_per_unit": 122.0,
                "metrics": {"ttft_ms": 200.0, "tpot_ms": 14.0},
                "pool_config": vb_pool,
            },
        )
        assert (
            cli.main(["verify-bundle", "--case", "c_vb", "--mode", "s3_gate", "--dir", str(s3_dir)])
            == 13
        )
        s3_notrials = json.loads(capsys.readouterr().out)
        assert s3_notrials["ok"] is False
        assert s3_notrials["gate_code"] == C.G15_FORMAL_CONTRACT_VIOLATION

        # Restore real verdict, break script checksum -> s3_gate fails with G15 (rc=13)
        _write_json(s3_dir / "abba_verdict.json", real_verdict)
        eng_sh.write_text("#!/bin/sh\necho tampered\n", encoding="utf-8")
        assert (
            cli.main(["verify-bundle", "--case", "c_vb", "--mode", "s3_gate", "--dir", str(s3_dir)])
            == 13
        )
        s3_fail = json.loads(capsys.readouterr().out)
        assert s3_fail["ok"] is False
        assert s3_fail["gate_code"] == C.G15_FORMAL_CONTRACT_VIOLATION

        # 3) formal_e2e pass & fail
        fe_dir = write_formal_run_bundle(cdir / "s4_pass", case_id="c_vb")
        assert (
            cli.main(
                ["verify-bundle", "--case", "c_vb", "--mode", "formal_e2e", "--dir", str(fe_dir)]
            )
            == 0
        )
        fe_out = json.loads(capsys.readouterr().out)
        assert fe_out["ok"] is True
        assert fe_out["data"]["physical_device_count"] == 16

        fe_bad = write_formal_run_bundle(
            cdir / "s4_bad", case_id="c_vb", warmup_request_count=5, disable_client_warmup="0"
        )
        assert (
            cli.main(
                ["verify-bundle", "--case", "c_vb", "--mode", "formal_e2e", "--dir", str(fe_bad)]
            )
            == 13
        )
        fe_fail = json.loads(capsys.readouterr().out)
        assert fe_fail["ok"] is False
        assert fe_fail["gate_code"] == C.G15_FORMAL_CONTRACT_VIOLATION

    @pytest.mark.parametrize("formal", [False, True], ids=["boot_fix", "s4"])
    def test_audit_sign_binds_declared_script_paths(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
        formal: bool,
    ) -> None:
        _, seal, case, inst = _init_sealed_case(
            tmp_path, monkeypatch, capsys, case_id="audit_paths"
        )
        attempt = case / "rounds/r1/attempt_1"
        bundle = attempt / "s3_bundle" if formal else case / "y0_bundle"
        run = write_formal_run_bundle(attempt / "s4_run", case_id=case.name) if formal else bundle
        scripts = {"engine_launch": "bin/start.sh", "client_bench": "bin/bench.sh"}
        (bundle / "bin").mkdir(parents=True)
        for name in scripts.values():
            (bundle / name).write_text("exit 0\n")
        checksums = {name: SS._sha256_file(bundle / name) for name in scripts.values()}
        handoff = {
            "commit_sha": DEFAULT_CAND_COMMIT,
            "scripts": scripts,
            "sha256_checksums": checksums,
        }
        manifest = bundle / "handoff_manifest.json"
        notes = case / "review.md"
        notes.write_text("Checked the declared scripts.")
        token = SS.issue_or_consume_audit_token(
            seal, inst, action="issue", run_dir=str(run), commit_c=DEFAULT_CAND_COMMIT
        )
        monkeypatch.setenv(C.ENV_ROLE, C.ROLE_AUDITOR)
        args = [
            "audit-sign",
            "--case",
            case.name,
            "--run-dir",
            str(run),
            "--notes",
            str(notes),
            "--verdict",
            "PASS",
            "--audit-token",
            token,
        ]
        _write_json(manifest, {"commit_sha": DEFAULT_CAND_COMMIT, "scripts": scripts})
        assert cli.main(args) == 14
        _write_json(manifest, handoff | {"launch_script": "other.sh"})
        assert cli.main(args) == 14
        _write_json(manifest, handoff)
        assert cli.main(args) == 0
        signed = read_json(run / "audit_receipt.json")
        if formal:
            assert signed["handoff_manifest_sha256"] == SS._sha256_file(manifest)
        else:
            assert checksums.items() <= signed["files_sha256"].items()
        assert V.verify_audit_and_commit_binding(run, require_receipt=True).passed
        launch = scripts["engine_launch"]
        (bundle / launch).write_text("exit 1\n")
        assert not V.verify_audit_and_commit_binding(run, require_receipt=True).passed
        checksums[launch] = SS._sha256_file(bundle / launch)
        _write_json(manifest, handoff)
        assert not V.verify_audit_and_commit_binding(run, require_receipt=True).passed

    def test_cmd_audit_sign_files_sha256_anti_replay_and_errors(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        _, seal, cdir, inst = _init_sealed_case(tmp_path, monkeypatch, capsys, case_id="c_aud")
        rdir = write_formal_run_bundle(cdir / "s4_run", case_id="c_aud")
        notes = cdir / "audit_notes.md"
        notes.write_text("# Audit Notes\nAll checks verified.\n", encoding="utf-8")

        tok_pass = SS.issue_or_consume_audit_token(
            seal, inst, action="issue", run_dir=str(rdir.resolve()), commit_c=DEFAULT_CAND_COMMIT
        )

        # Non-auditor rejected -> G07 (rc=12)
        monkeypatch.setenv(C.ENV_ROLE, C.ROLE_WORKER)
        assert (
            cli.main(
                [
                    "audit-sign",
                    "--case",
                    "c_aud",
                    "--run-dir",
                    str(rdir),
                    "--verdict",
                    "PASS",
                    "--notes",
                    str(notes),
                    "--audit-token",
                    tok_pass,
                ]
            )
            == 12
        )
        assert json.loads(capsys.readouterr().out)["gate_code"] == C.G07_ARCH_NOTE_ISOLATION

        # Valid auditor PASS signing
        monkeypatch.setenv(C.ENV_ROLE, C.ROLE_AUDITOR)
        assert (
            cli.main(
                [
                    "audit-sign",
                    "--case",
                    "c_aud",
                    "--run-dir",
                    str(rdir),
                    "--verdict",
                    "PASS",
                    "--notes",
                    str(notes),
                    "--audit-token",
                    tok_pass,
                ]
            )
            == 0
        )
        adoc = json.loads(capsys.readouterr().out)
        assert adoc["ok"] is True
        assert adoc["data"]["verdict"] == "PASS"
        assert adoc["data"]["commit_c"] == DEFAULT_CAND_COMMIT

        receipt = json.loads((rdir / "audit_receipt.json").read_text("utf-8"))
        assert receipt["schema_version"] == "rsi.audit_receipt.v1"
        assert "meta_and_git.json" in receipt["files_sha256"]
        assert "run_invocation.json" in receipt["files_sha256"]
        assert "pre_score_cache_zero.json" in receipt["files_sha256"]
        assert "client_raw/profile_export_aiperf.json" in receipt["files_sha256"]
        assert receipt["files_sha256"]["meta_and_git.json"] == SS._sha256_file(
            rdir / "meta_and_git.json"
        )
        # External seal updated to cover audit_receipt.json
        seal_doc = SS.verify_hmac_seal(cdir, seal, inst)
        assert "s4_run/audit_receipt.json" in seal_doc["files_sha256"]

        # Anti-replay #1: existing audit_receipt.json blocks re-signing -> G16 (rc=14)
        assert (
            cli.main(
                [
                    "audit-sign",
                    "--case",
                    "c_aud",
                    "--run-dir",
                    str(rdir),
                    "--verdict",
                    "PASS",
                    "--notes",
                    str(notes),
                    "--audit-token",
                    tok_pass,
                ]
            )
            == 14
        )
        assert json.loads(capsys.readouterr().out)["gate_code"] == C.G16_AUDITOR_REJECTED

        # Anti-replay #2: reusing consumed token on a fresh run dir -> G16 (rc=14)
        rdir2 = write_formal_run_bundle(cdir / "s4_run_2", case_id="c_aud")
        assert (
            cli.main(
                [
                    "audit-sign",
                    "--case",
                    "c_aud",
                    "--run-dir",
                    str(rdir2),
                    "--verdict",
                    "PASS",
                    "--notes",
                    str(notes),
                    "--audit-token",
                    tok_pass,
                ]
            )
            == 14
        )
        assert json.loads(capsys.readouterr().out)["gate_code"] == C.G16_AUDITOR_REJECTED

        # REJECT verdict with fresh token writes receipt and returns rc=14 with G16
        tok_rej = SS.issue_or_consume_audit_token(
            seal, inst, action="issue", run_dir=str(rdir2.resolve()), commit_c=DEFAULT_CAND_COMMIT
        )
        assert (
            cli.main(
                [
                    "audit-sign",
                    "--case",
                    "c_aud",
                    "--run-dir",
                    str(rdir2),
                    "--verdict",
                    "REJECT",
                    "--notes",
                    str(notes),
                    "--audit-token",
                    tok_rej,
                ]
            )
            == 14
        )
        rdoc = json.loads(capsys.readouterr().out)
        assert rdoc["ok"] is False
        assert rdoc["gate_code"] == C.G16_AUDITOR_REJECTED
        assert json.loads((rdir2 / "audit_receipt.json").read_text("utf-8"))["verdict"] == "REJECT"

        # Error branches: missing meta/handoff, bad commit SHA, symlink client_raw
        empty_r = cdir / "s4_empty"
        empty_r.mkdir()
        assert (
            cli.main(
                [
                    "audit-sign",
                    "--case",
                    "c_aud",
                    "--run-dir",
                    str(empty_r),
                    "--verdict",
                    "PASS",
                    "--notes",
                    str(notes),
                    "--audit-token",
                    "deadbeef",
                ]
            )
            == 14
        )
        assert json.loads(capsys.readouterr().out)["gate_code"] == C.G16_AUDITOR_REJECTED

        bad_sha_r = cdir / "s4_bad_sha"
        bad_sha_r.mkdir()
        _write_json(bad_sha_r / "meta_and_git.json", {"commit_c": "not_40_hex"})
        assert (
            cli.main(
                [
                    "audit-sign",
                    "--case",
                    "c_aud",
                    "--run-dir",
                    str(bad_sha_r),
                    "--verdict",
                    "PASS",
                    "--notes",
                    str(notes),
                    "--audit-token",
                    "deadbeef",
                ]
            )
            == 14
        )
        assert json.loads(capsys.readouterr().out)["gate_code"] == C.G16_AUDITOR_REJECTED

        sym_r = cdir / "s4_sym"
        sym_r.mkdir()
        _write_json(sym_r / "meta_and_git.json", {"commit_c": DEFAULT_CAND_COMMIT})
        outside_raw = tmp_path / "outside_raw"
        outside_raw.mkdir()
        (sym_r / "client_raw").symlink_to(outside_raw)
        assert (
            cli.main(
                [
                    "audit-sign",
                    "--case",
                    "c_aud",
                    "--run-dir",
                    str(sym_r),
                    "--verdict",
                    "PASS",
                    "--notes",
                    str(notes),
                    "--audit-token",
                    "deadbeef",
                ]
            )
            == 14
        )
        assert json.loads(capsys.readouterr().out)["gate_code"] == C.G16_AUDITOR_REJECTED

    def test_cmd_board_port_validation_on_ready_and_main_generic_exception(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        _, _, cdir, _ = _init_sealed_case(tmp_path, monkeypatch, capsys, case_id="c_brd")

        # Invalid ports: equal ports, out-of-range ports -> rc=2
        assert (
            cli.main(
                ["board", "--case", "c_brd", "--port-project", "8800", "--port-timeline", "8800"]
            )
            == 2
        )
        assert json.loads(capsys.readouterr().out)["ok"] is False
        assert (
            cli.main(["board", "--case", "c_brd", "--port-project", "0", "--port-timeline", "8801"])
            == 2
        )
        assert json.loads(capsys.readouterr().out)["ok"] is False
        assert (
            cli.main(
                ["board", "--case", "c_brd", "--port-project", "8801", "--port-timeline", "70000"]
            )
            == 2
        )
        assert json.loads(capsys.readouterr().out)["ok"] is False

        # Real serve_boards via CLI: trigger SIGINT inside wrapped on_ready callback to prove clean shutdown
        pp, pt = _two_free_ports()
        real_serve = cli.serve_boards
        seen_ready: list[bool] = []

        def _serve_and_stop(
            case_dir: Path,
            *,
            port_project: int,
            port_timeline: int,
            on_ready: Any = None,
        ) -> None:
            def _wrapped_ready() -> None:
                if on_ready is not None:
                    on_ready()
                seen_ready.append(True)
                threading.Thread(
                    target=lambda: os.kill(os.getpid(), signal.SIGINT), daemon=True
                ).start()

            real_serve(
                case_dir,
                port_project=port_project,
                port_timeline=port_timeline,
                on_ready=_wrapped_ready,
            )

        monkeypatch.setattr(cli, "serve_boards", _serve_and_stop)
        assert (
            cli.main(
                ["board", "--case", "c_brd", "--port-project", str(pp), "--port-timeline", str(pt)]
            )
            == 0
        )
        assert seen_ready == [True]
        bdoc = json.loads(capsys.readouterr().out)
        assert bdoc["ok"] is True
        assert bdoc["data"]["project_url"] == f"http://127.0.0.1:{pp}/"
        assert bdoc["data"]["timeline_url"] == f"http://127.0.0.1:{pt}/"

        # Generic unexpected exception caught by main() -> rc=1 with error_type
        (cdir / "loop_state.json").unlink()
        assert cli.main(["stop", "--case", "c_brd", "--reason", "test missing loop_state"]) == 1
        edoc = json.loads(capsys.readouterr().out)
        assert edoc["ok"] is False
        assert edoc["data"]["error_type"] == "FileNotFoundError"


# ===========================================================================
# 3. rsi/board/server.py
# ===========================================================================


class TestBoardServerUnit:
    def test_scalar_and_helper_functions(self, tmp_path: Path) -> None:
        # _rjson
        assert board_srv._rjson(tmp_path / "missing.json") is None
        bad = tmp_path / "bad.json"
        bad.write_text("{not-json", encoding="utf-8")
        assert board_srv._rjson(bad) is None
        scalar = tmp_path / "scalar.json"
        scalar.write_text("42", encoding="utf-8")
        assert board_srv._rjson(scalar) is None
        good = _write_json(tmp_path / "good.json", {"a": 1})
        assert board_srv._rjson(good) == {"a": 1}

        # _num / _inum reject bools
        assert board_srv._num(3.5) == 3.5
        assert board_srv._num(True, 9.0) == 9.0
        assert board_srv._num("7", 2.0) == 2.0
        assert board_srv._inum(7.9) == 7
        assert board_srv._inum(False, 5) == 5

        # _ptr_entry with ledger round fallback
        ledger = [{"commit_sha": DEFAULT_CAND_COMMIT, "round": 4}]
        champ = board_srv._ptr_entry(
            {
                "commit": DEFAULT_CAND_COMMIT,
                "tok_s_per_unit": 145.67891,
                "operating_point": {"candidate_concurrency": 32, "roofline_headroom_pct": 12.345},
            },
            ledger,
            is_champ=True,
        )
        assert champ["round_id"] == 4
        assert champ["arch_label"] == "champion"
        assert champ["optimal_concurrency"] == 32
        assert champ["tok_s_per_unit"] == 145.6789
        assert champ["roofline_headroom_pct"] == 12.35

        trunk = board_srv._ptr_entry(None, ledger, is_champ=False)
        assert trunk["arch_label"] == "trunk"
        assert trunk["tok_s_per_unit"] == 0.0

        # _enrich across GRAY / GREEN / RED and EXACT_SKIP / PASS / FAIL
        e_skip = board_srv._enrich("t0", "worker", "PENDING", True, None)
        assert e_skip["activation_proof_status"] == "GRAY"
        assert e_skip["min_accuracy_status"] == "EXACT_SKIP"

        e_green = board_srv._enrich(
            "t1",
            "worker",
            "PENDING",
            False,
            {
                "status": "PASS",
                "activation_verified": True,
                "activation_proof": {"locator": "engine.log::HIT"},
                "fallback_count": 0,
                "accuracy_min_summary": {
                    "passed": True,
                    "baseline_score": 0.8,
                    "candidate_score": 0.84,
                },
            },
        )
        assert e_green["activation_proof_status"] == "GREEN"
        assert e_green["min_accuracy_status"] == "PASS"
        assert e_green["min_accuracy_delta_pct"] == 5.0

        e_red = board_srv._enrich(
            "t2",
            "worker",
            "RUNNING",
            False,
            {
                "activation_verified": True,
                "fallback_count": 2,
                "accuracy_min_summary": {
                    "passed": False,
                    "baseline_score": 0.8,
                    "candidate_score": 0.7,
                },
            },
        )
        assert e_red["activation_proof_status"] == "RED"
        assert e_red["min_accuracy_status"] == "FAIL"
        assert e_red["min_accuracy_delta_pct"] == -12.5

        e_green_noloc = board_srv._enrich(
            "t3", "worker", "PASS", True, {"activation_verified": True}
        )
        assert e_green_noloc["activation_proof_status"] == "GREEN"

    def test_build_tasks_s3_recon_compute_and_build_board_state(self, tmp_path: Path) -> None:
        assert board_srv._build_s3_recon(None)["recommended_concurrency"] == 0

        cdir = tmp_path / "case_board"
        cdir.mkdir()
        spec = build_case_spec(case_id="case_board")
        spec["target"]["allowed_nodes"] = ["n0", "n1", "n2"]
        _write_json(cdir / "case_spec.json", spec)

        ls = build_loop_state(
            case_id="case_board", stage=C.S3_INTEGRATE, current_round=2, current_attempt=3
        )
        ls["best_champion"]["tok_s_per_unit"] = 100.0
        ls["working_trunk"]["tok_s_per_unit"] = 115.0
        ls["quarantined_nodes"] = [{"node_id": "n2", "reason": "ecc_error"}]
        ls["node_leases"] = {"n0": {"task_id": "t1", "run_tag": "rt1", "mem_used_mib": 1024}}
        _write_json(cdir / "loop_state.json", ls)
        (cdir / "e2e_ledger.jsonl").write_text(
            json.dumps({"commit_sha": DEFAULT_BASE_COMMIT, "round": 1}) + "\n\n{bad_line\n",
            encoding="utf-8",
        )

        adir = cdir / "rounds" / "r2" / "attempt_3"
        _write_json(
            adir / "wave_manifest.json",
            {
                "base_trunk": {"commit_sha": DEFAULT_CAND_COMMIT},
                "tasks": [
                    {"task_id": "t1", "role": "worker", "status": "PASS", "pixelwise_exact": False},
                    {"task_id": "t1", "role": "worker", "status": "DUP"},
                ],
            },
        )
        _write_json(
            adir / "module_runs" / "t1" / "worker_result.json",
            {"status": "PASS", "activation_verified": True, "fallback_count": 0},
        )
        _write_json(
            adir / "module_runs" / "t_extra" / "worker_result.json",
            {
                "role": "profiler",
                "status": "PASS",
                "pixelwise_exact": True,
                "activation_verified": True,
            },
        )
        _write_json(
            adir / "sizing_recommendation.json",
            {
                "recommended_operating_point": {
                    "concurrency_c_star": 16,
                    "predicted_tok_s_per_unit": 120.2,
                    "pool_config": {"tp": 8, "dp": 2},
                },
                "narrow_sweep_grid": [16, 24],
            },
        )
        _write_json(
            adir / "s3_bundle" / "abba_verdict.json",
            {
                "schema_version": "rsi.abba_verdict.v1",
                "passed": True,
                "abba_verified": True,
                "selection_method": "narrow_sweep",
                "sweep_triggered": True,
                "concurrency": 16,
                "selected_concurrency": 24,
                "measured_tok_s_per_unit": 120.5,
                "observed_at_c_star_tok_s_per_unit": 110.0,
                "sizing_error_pct": 8.5,
                "signed_error_pct": -8.5,
                "pool_config": {"tp": 8, "dp": 2},
                "probed_points": [
                    {
                        "concurrency": 16,
                        "pool_config": {"tp": 8, "dp": 2},
                        "tok_s_per_unit": 110.0,
                        "sla_met": True,
                        "point_role": "abba",
                    },
                    {
                        "concurrency": 24,
                        "pool_config": {"tp": 8, "dp": 2},
                        "tok_s_per_unit": 120.5,
                        "sla_met": True,
                        "point_role": "narrow_sweep",
                    },
                ],
            },
        )
        _write_json(
            adir / "failure_receipt.json",
            {
                "triggered_gate_id": C.G14_ACCURACY_OR_TAU_FAILED,
                "failed_stage": C.S3_INTEGRATE,
                "io_scribe_summary": "accuracy dropped on long ctx",
            },
        )

        # compute_board_state must be strictly read-only
        state = board_srv.compute_board_state(cdir)
        assert not (cdir / "board_state.json").exists()
        assert state["case_id"] == "case_board"
        assert state["round_id"] == 2
        assert state["attempt_id"] == 3
        assert state["commit_c"] == DEFAULT_CAND_COMMIT
        assert state["active_failure_receipt"]["present"] is True
        assert state["active_failure_receipt"]["gate_code"] == C.G14_ACCURACY_OR_TAU_FAILED
        assert state["pointers"]["working_trunk"]["delta_vs_champion_pct"] == 15.0
        nodes_by_id = {n["node_id"]: n for n in state["allowed_nodes"]}
        assert nodes_by_id["n0"]["status"] == "LEASED"
        assert nodes_by_id["n1"]["status"] == "IDLE"
        assert nodes_by_id["n2"]["status"] == "QUARANTINED"
        assert nodes_by_id["n2"]["quarantine_reason"] == "ecc_error"
        assert [t["task_id"] for t in state["tasks"]] == ["t1", "t_extra"]
        s3r = state["s3_sizing_reconciliation"]
        assert s3r["recommended_concurrency"] == 16
        assert s3r["selected_concurrency"] == 24
        assert s3r["abba_verified"] is True
        assert len(s3r["probed_points"]) == 2

        # Fallback path in _build_s3_recon when abba_verdict is absent and handoff_manifest locks concurrency
        adir_fb = tmp_path / "attempt_fb"
        _write_json(
            adir_fb / "s3_bundle" / "handoff_manifest.json",
            {
                "locked_operating_point": {
                    "candidate_concurrency": 48,
                    "selection_method": "narrow_sweep",
                }
            },
        )
        fb_recon = board_srv._build_s3_recon(adir_fb)
        assert fb_recon["selected_concurrency"] == 48
        assert fb_recon["sweep_triggered"] is True

        # Candidate-only selection (`passed=True`, `abba_verified=False`) MUST NOT be reported as abba_verified=True!
        adir_cand_only = tmp_path / "attempt_cand_only"
        _write_json(
            adir_cand_only / "s3_bundle" / "abba_verdict.json",
            {
                "passed": True,
                "abba_verified": False,
                "selection_method": "abba_direct",
                "concurrency": 16,
                "selected_concurrency": 16,
                "measured_tok_s_per_unit": 130.0,
            },
        )
        cand_only_recon = board_srv._build_s3_recon(adir_cand_only)
        assert cand_only_recon["abba_verified"] is False
        assert cand_only_recon["selected_concurrency"] == 16

        # build_board_state writes atomically to disk
        written = board_srv.build_board_state(cdir)
        assert (cdir / "board_state.json").is_file()
        assert json.loads((cdir / "board_state.json").read_text("utf-8")) == written

    def test_session_usage_follows_last_inference_not_history_or_reused_task_id(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest
    ) -> None:
        def models(cmd, **kwargs):
            assert cmd[1:] == ["models", "list", "--format", "json"]
            variants = [
                {"model_uid": "variant", "max_context_tokens": 1_000_000},
                {"model_uid": "unknown", "max_context_tokens": None},
            ]
            data = {"families": [{"variants": variants}]}
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps(data).encode())

        board_srv._model_windows.cache_clear()
        request.addfinalizer(board_srv._model_windows.cache_clear)
        monkeypatch.setattr(subprocess, "run", models)
        board = {"stage": C.S2_OPTIMIZE, "round_id": 1, "attempt_id": 2}
        task = {"task_id": "work", "role": "worker", "session_id": "s", "context_tokens": 9_000_000}
        _write_json(
            tmp_path / "agent_sessions.json",
            [
                dict(task, attempt_id=1, status="COMPLETED"),
                dict(task, attempt_id=2, status="RUNNING", requested_permission_mode="dangerous"),
                dict(task, task_id="other", status="ABORTED"),
            ],
        )
        trace = {
            "agent": {"extra": {"permission_mode": "Autonomous"}},
            "session_id": "s",
            "steps": [
                {"source": "agent", "metrics": {"prompt_tokens": 800_000}},
                {"source": "user"},
                {
                    "source": "agent",
                    "extra": {"generation_model": "variant"},
                    "metrics": {"prompt_tokens": 150_000, "cached_tokens": 145_000},
                },
                {"source": "tool"},
            ],
            "final_metrics": {"total_prompt_tokens": 9_000_000},
        }
        path = tmp_path / "dispatches/work_trace.json"
        _write_json(path, trace)
        old, active, missing = board_srv._normalize_sessions(tmp_path, board)
        assert old["context_tokens"] is missing["context_zone"] is None
        assert active["context_tokens"] == 150_000 and active["context_usage_percent"] == 15
        assert (
            active["permission_mode"] == "Autonomous"
            and active["requested_permission_mode"] == "dangerous"
        )
        trace["steps"].append({"source": "user"})
        _write_json(path, trace)
        assert board_srv._normalize_sessions(tmp_path, board)[1]["context_tokens"] is None
        trace["steps"].append(
            {"source": "agent", "model_name": "unknown", "metrics": {"prompt_tokens": 42}}
        )
        _write_json(path, trace)
        latest = board_srv._normalize_sessions(tmp_path, board)[1]
        assert latest["context_tokens"] == 42 and latest["context_usage_percent"] is None

    def test_board_requires_matching_attempt_outcome_and_frozen_review(
        self, tmp_path: Path
    ) -> None:
        attempt = tmp_path / "rounds/r2/attempt_1"
        manifest = attempt / "wave_manifest.json"
        task = {"task_id": "w", "role": "worker", "status": "APPROVED_FOR_S3"}
        _write_json(manifest, {"tasks": [task]})
        _write_json(attempt / "module_runs/w/worker_result.json", {"status": "PASS"})
        _write_json(
            tmp_path / "agent_sessions.json",
            [dict(task, round_id=2, attempt_id=1, stage=C.S2_OPTIMIZE, status="COMPLETED")],
        )
        frozen = {"module_outcomes": {"w": {"status": "failed"}}}
        state = {
            "current_round": 2,
            "current_attempt": 1,
            "stage": C.S2_OPTIMIZE,
            "frozen_attempt_contracts": {"r2_a1": frozen},
        }

        def snapshot():
            _write_json(tmp_path / "loop_state.json", state)
            return board_srv.compute_board_state(tmp_path)

        initial = snapshot()
        row = initial["tasks"][0]
        assert (row["session_status"], row["reported_status"], row["status"]) == (
            "COMPLETED",
            "PASS",
            "FAILED",
        )
        assert row["review_status"] is None
        assert board_srv._normalize_sessions(tmp_path, initial)[0]["delivery"]["status"] == "FAILED"
        frozen["module_outcomes"]["w"] = "succeeded"
        assert snapshot()["tasks"][0]["review_status"] is None
        frozen["wave_manifest_sha256"] = SS._sha256_file(manifest)
        assert snapshot()["tasks"][0]["review_status"] == "APPROVED_FOR_S3"
        _write_json(manifest, {"tasks": [dict(task, title="later change")]})
        assert snapshot()["tasks"][0]["review_status"] is None
        state["current_attempt"] = 2
        assert snapshot()["tasks"] == []
        _write_json(attempt.parent / "attempt_2/wave_manifest.json", {"tasks": [task]})
        newer = snapshot()["tasks"][0]
        assert (
            newer["status"] == "PENDING"
            and newer["session_status"] is newer["review_status"] is None
        )

    def test_sess_row_and_normalize_sessions_three_tiers_and_lights(self, tmp_path: Path) -> None:
        cdir = tmp_path / "case_sess"
        cdir.mkdir()
        board = {
            "stage": C.S2_OPTIMIZE,
            "round_id": 2,
            "attempt_id": 1,
            "updated_at": "2026-01-15T00:00:00Z",
            "tasks": [{"task_id": "t1", "role": "worker", "status": "PASS"}],
        }

        # Task reports and retained resume IDs are not live sessions.
        ls = build_loop_state(case_id="case_sess")
        ls["active_agent_sessions"] = {"architect_session_id": "arch-1"}
        _write_json(cdir / "loop_state.json", ls)
        assert board_srv._normalize_sessions(cdir, board) == []

        # Explicit agent_sessions.json overrides synthesis with 3-tier classification & lights
        _write_json(
            cdir / "agent_sessions.json",
            [
                "skip_non_dict",
                {
                    "session_id": "sess-heavy",
                    "role": "architect",
                    "status": "COMPLETED",
                    "context_tokens": 100_000,
                    "context_window_size": 400_000,
                    "duration_s": 12.3456,
                    "tool_calls_count": 4,
                    "resumed": True,
                },
                {
                    "session_id": "sess-med",
                    "role": "worker",
                    "task_id": "t1",
                    "status": "RUNNING",
                    "context_tokens": 350_000,
                    "context_window_size": 550_000,
                    "duration_s": 55.1,
                },
                {
                    "session_id": "sess-light",
                    "role": "io_scribe",
                    "task_id": "scribe_1",
                    "status": "COMPLETED",
                    "context_tokens": 500_000,
                    "context_window_size": 520_000,
                },
            ],
        )
        rows = board_srv._normalize_sessions(cdir, board)
        assert len(rows) == 3
        by_id = {x["session_id"]: x for x in rows}
        assert (by_id["sess-heavy"]["tier"], by_id["sess-heavy"]["context_zone"]) == (
            "heavy",
            "green",
        )
        assert (by_id["sess-med"]["tier"], by_id["sess-med"]["context_zone"]) == (
            "medium",
            "yellow",
        )
        assert (by_id["sess-light"]["tier"], by_id["sess-light"]["context_zone"]) == (
            "light",
            "red",
        )

    def test_serve_boards_real_http_dual_ports_read_only_mtime_and_cleanup(
        self, tmp_path: Path
    ) -> None:
        cdir = tmp_path / "case_http"
        cdir.mkdir()
        _write_json(cdir / "case_spec.json", build_case_spec(case_id="case_http"))
        _write_json(cdir / "loop_state.json", build_loop_state(case_id="case_http"))
        _write_json(
            cdir / "agent_sessions.json",
            [
                {
                    "session_id": "h1",
                    "role": "architect",
                    "context_tokens": 50_000,
                    "context_window_size": 200_000,
                    "status": "ACTIVE",
                },
                {
                    "session_id": "m1",
                    "role": "worker",
                    "task_id": "t1",
                    "context_tokens": 330_000,
                    "context_window_size": 510_000,
                    "status": "PASS",
                },
                {
                    "session_id": "l1",
                    "role": "io_scribe",
                    "context_tokens": 480_000,
                    "context_window_size": 520_000,
                    "status": "COMPLETED",
                },
            ],
        )
        board_srv.build_board_state(cdir)
        bs_path = cdir / "board_state.json"
        # Pin mtime to an older timestamp so any accidental write during GET is unmistakably caught.
        os.utime(bs_path, (1_700_000_000, 1_700_000_000))
        mtime_before = bs_path.stat().st_mtime_ns
        bytes_before = bs_path.read_bytes()

        pp, pt = _two_free_ports()
        results: dict[str, Any] = {}
        errors: list[BaseException] = []

        def _client_probe() -> None:
            try:
                # Project board (8796 role)
                results["p_root"] = _http_get(f"http://127.0.0.1:{pp}/")
                results["p_idx"] = _http_get(f"http://127.0.0.1:{pp}/index.html")
                results["p_api"] = _http_get(f"http://127.0.0.1:{pp}/api/state?v=1")
                results["p_404"] = _http_get(f"http://127.0.0.1:{pp}/404")

                # Timeline board (8795 role)
                results["t_root"] = _http_get(f"http://127.0.0.1:{pt}/")
                results["t_idx"] = _http_get(f"http://127.0.0.1:{pt}/index.html")
                results["t_api"] = _http_get(f"http://127.0.0.1:{pt}/api/state")
                results["t_404"] = _http_get(f"http://127.0.0.1:{pt}/missing")
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)
            finally:
                os.kill(os.getpid(), signal.SIGINT)

        def _on_ready() -> None:
            threading.Thread(target=_client_probe, daemon=True).start()

        prev_int = signal.getsignal(signal.SIGINT)
        board_srv.serve_boards(cdir, port_project=pp, port_timeline=pt, on_ready=_on_ready)
        assert signal.getsignal(signal.SIGINT) == prev_int
        assert errors == [], f"Client HTTP probe failed: {errors!r}"

        # Assert project board responses
        assert results["p_root"][0] == 200
        assert "RSI Project Board (8796)" in results["p_root"][2].decode("utf-8")
        assert results["p_idx"][0] == 200
        assert results["p_api"][0] == 200
        assert results["p_api"][1]["cache-control"] == "no-store"
        p_json = json.loads(results["p_api"][2].decode("utf-8"))
        assert p_json["case_id"] == "case_http"
        assert len(p_json["agent_sessions"]) == 3
        assert results["p_404"][0] == 404
        assert json.loads(results["p_404"][2].decode("utf-8"))["ok"] is False

        # Assert timeline board responses
        assert results["t_root"][0] == 200
        assert "RSI Session Timeline (8795)" in results["t_root"][2].decode("utf-8")
        assert results["t_idx"][0] == 200
        assert results["t_api"][0] == 200
        t_json = json.loads(results["t_api"][2].decode("utf-8"))
        assert t_json["case_id"] == "case_http"
        assert [s["context_zone"] for s in t_json["lanes"]["heavy"]] == ["green"]
        assert [s["context_zone"] for s in t_json["lanes"]["medium"]] == ["yellow"]
        assert [s["context_zone"] for s in t_json["lanes"]["light"]] == ["red"]
        assert results["t_404"][0] == 404

        # Critical invariant: HTTP GET MUST NEVER overwrite board_state.json on disk!
        assert bs_path.stat().st_mtime_ns == mtime_before
        assert bs_path.read_bytes() == bytes_before

        # Error cleanup path: if timeline port is already bound, psrv must be closed and OSError raised
        blocker = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        blocker.bind(("127.0.0.1", 0))
        blocker.listen(1)
        busy_port = int(blocker.getsockname()[1])
        free_proj = _free_port()
        try:
            with pytest.raises(OSError):
                board_srv.serve_boards(cdir, port_project=free_proj, port_timeline=busy_port)
        finally:
            blocker.close()


# ===========================================================================
# 4. rsi/kb.py
# ===========================================================================


class TestKbUnit:
    def test_kb_index_find_route_show_resolve_and_index_only_fallback(self, tmp_path: Path) -> None:
        kb_dir = _build_clean_kb(tmp_path / "kb_clean")

        # kb_index write=False then write=True
        idx_mem = kb_mod.kb_index(kb_dir, write=False)
        assert not (kb_dir / "index.json").exists()
        assert idx_mem["schema_version"] == "rsi.kb_index.v2"
        assert idx_mem["stats"]["principles"] == 1
        assert idx_mem["stats"]["problems"] == 1
        assert idx_mem["stats"]["topics"] == 1
        assert idx_mem["stats"]["methods"] == 3
        assert idx_mem["stats"]["refnotes"] == 2
        assert idx_mem["alias_map"]["legacy.radix.v1"] == "kvcache.radix_align"

        idx_disk = kb_mod.kb_index(kb_dir, write=True)
        assert (kb_dir / "index.json").is_file()
        assert json.loads((kb_dir / "index.json").read_text("utf-8"))["stats"] == idx_disk["stats"]

        # _resolve_alias: direct, multi-hop chain, self-alias, and cycle
        assert kb_mod._resolve_alias("canon", {"a": "canon"}) == ("canon", None)
        assert kb_mod._resolve_alias("old1", {"old1": "old2", "old2": "canon"}) == ("canon", "old1")
        assert kb_mod._resolve_alias("self", {"self": "self"}) == ("self", None)
        with pytest.raises(ValueError, match="Alias cycle"):
            kb_mod._resolve_alias("c1", {"c1": "c2", "c2": "c1"})

        # kb_find filters, scoring, limit, and validation errors
        hits_alias = kb_mod.kb_find(kb_dir, query="legacy.radix.v1")
        assert hits_alias[0]["id"] == "kvcache.radix_align"
        hits_multi = kb_mod.kb_find(
            kb_dir, query="radix alignment", domain="kvcache", lvl="L2", limit=1
        )
        assert len(hits_multi) == 1
        assert hits_multi[0]["id"] == "kvcache.radix_align"
        assert kb_mod.kb_find(kb_dir, domain="kvcache", lvl="P0")[0]["id"] == "P0.roofline"
        assert kb_mod.kb_find(kb_dir, lvl="Q")[0]["id"] == "Q.kv.thrash"
        assert kb_mod.kb_find(kb_dir, query="zzzz_no_match") == []
        with pytest.raises(ValueError, match="Invalid lvl"):
            kb_mod.kb_find(kb_dir, lvl="BAD")  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="limit must be positive"):
            kb_mod.kb_find(kb_dir, limit=0)

        # kb_route: list and comma-string traits, routing_rules + requires_traits scoring
        routed = kb_mod.kb_route(kb_dir, "workload:multi_turn, bottleneck:prefill, radix_ready")
        assert routed["matched_domains"] == ["kvcache"]
        assert routed["entry_ids"][0] == "kvcache.radix_align"
        assert len(routed["matched_rules"]) == 1
        assert routed["matched_rules"][0]["first_methods"] == ["kvcache.radix_align"]

        routed_ttft = kb_mod.kb_route(kb_dir, ["workload:multi_turn", "bottleneck:ttft"])
        assert "kvcache.pin_system" in routed_ttft["entry_ids"]
        assert "kvcache.radix_align" in routed_ttft["entry_ids"]  # via routing rule first_methods

        # kb_show: entry, alias, domain_tree (including orphan method), pagination, errors
        shown = kb_mod.kb_show(kb_dir, "legacy.radix.v2", page=1, page_size_chars=120)
        assert shown["canonical_id"] == "kvcache.radix_align"
        assert shown["aliased_from"] == "legacy.radix.v2"
        assert shown["kind"] == "entry"
        assert shown["total_pages"] >= 2
        shown_p2 = kb_mod.kb_show(kb_dir, "legacy.radix.v2", page=2, page_size_chars=120)
        assert shown_p2["content"]
        shown_oob = kb_mod.kb_show(kb_dir, "legacy.radix.v2", page=999, page_size_chars=120)
        assert shown_oob["content"] == ""

        dom_tree = kb_mod.kb_show(kb_dir, "kvcache")
        assert dom_tree["kind"] == "domain_tree"
        assert "# Domain: kvcache" in dom_tree["content"]
        assert "kvcache.orphan_method" in dom_tree["content"]

        with pytest.raises(ValueError, match="Invalid pagination"):
            kb_mod.kb_show(kb_dir, "kvcache", page=0)
        with pytest.raises(KeyError):
            kb_mod.kb_show(kb_dir, "   ")
        with pytest.raises(KeyError):
            kb_mod.kb_show(kb_dir, "unknown.entry")

        # resolve_entry: all three calling conventions
        r1 = kb_mod.resolve_entry(kb_dir, "legacy.radix.v1")
        r2 = kb_mod.resolve_entry("legacy.radix.v1", kb_dir)
        r3 = kb_mod.resolve_entry("legacy.radix.v1", kb_data_dir=kb_dir)
        assert (
            r1["canonical_id"] == r2["canonical_id"] == r3["canonical_id"] == "kvcache.radix_align"
        )
        assert r1["sha256"] == r2["sha256"] == r3["sha256"]

        # Fallback scan when KB directory only contains index.json
        idx_only = tmp_path / "kb_idx_only"
        _write_json(
            idx_only / "index.json",
            {
                "entries": {
                    "m.one": {
                        "id": "m.one",
                        "domain": "decode",
                        "title": "Index Only Method",
                        "summary": "Loaded from index.json fallback.",
                        "requires_traits": ["decode:bound"],
                    }
                },
                "topics": [{"id": "decode.t1", "domain": "decode", "title": "Decode Topic"}],
                "methods": [{"id": "decode.m2", "domain": "decode", "title": "Decode Method 2"}],
                "aliases": {"old.m1": "m.one"},
            },
        )
        found = kb_mod.kb_find(idx_only, query="old.m1")
        assert [x["id"] for x in found] == ["m.one"]

    def test_resolve_domain_files_paths_dedupe_and_traversal_guard(self, tmp_path: Path) -> None:
        kb_root = tmp_path / "kb"
        kb_data = _build_clean_kb(kb_root / "data")
        _write_json(kb_data / "topics" / "kvcache.json", {"id": "kvcache", "methods": []})

        direct = kb_mod.resolve_domain_files(
            kb_data, ["kvcache", "kvcache", "../escape", "bad/dom", "", "missing_dom"]
        )
        assert direct == [
            str(kb_data / "domains" / "kvcache.json"),
            str(kb_data / "topics" / "kvcache.json"),
            str(kb_data / "topics" / "kvcache.prefix_reuse.json"),
        ]
        # Auto-descends into <kb_root>/data when domains/topics live under data/
        via_parent = kb_mod.resolve_domain_files(kb_root, ["kvcache"])
        assert via_parent == direct

    def test_kb_lint_clean_and_dirty_all_error_classes(self, tmp_path: Path) -> None:
        # Non-existent dir
        ok_missing, errs_missing = kb_mod.kb_lint(tmp_path / "does_not_exist")
        assert ok_missing is False
        assert any("does not exist" in e for e in errs_missing)

        # Clean KB passes with zero errors
        clean_dir = _build_clean_kb(tmp_path / "kb_lint_clean")
        assert kb_mod.kb_lint(clean_dir) == (True, [])

        # Dirty KB triggers missing fields, duplicates, dangling refnotes, alias cycles/conflicts,
        # private IP, home path, credential, raw timestamped logs, Python traceback, and bad JSON.
        dirty = tmp_path / "kb_lint_dirty"
        _write_json(
            dirty / "refnotes.json",
            {
                "refnotes": [
                    {"rn_id": "rn.valid.1", "anchor": "Valid", "status": "MEASURED"},
                    {"anchor": "Missing ID"},
                ]
            },
        )
        _write_json(dirty / "principles.json", {"principles": [{"name": "No ID"}]})
        _write_json(dirty / "domains" / "bad_dom.json", {"title": "Domain Without ID"})
        _write_json(dirty / "topics" / "not_obj.json", ["bad_topic_list"])
        (dirty / "topics" / "corrupt.json").write_text("{broken json", encoding="utf-8")

        raw_logs = "\n".join(f"2026-01-15 00:00:0{i} INFO line {i}" for i in range(6)) + "\n"
        (dirty / "topics" / "raw_log_dump.json").write_text(raw_logs, encoding="utf-8")
        _write_json(
            dirty / "topics" / "dirty.topic.json",
            {
                "id": "dirty.topic",
                "domain": "dirty",
                "methods": [
                    "not_a_dict",
                    {"title": "Missing ID"},
                    {
                        "id": "dirty.m_bad",
                        "title": "",
                        "summary": "",
                        "requires_traits": [],
                        "refnotes": ["rn.dangling.999"],
                        "aliases": ["shared.alias"],
                    },
                    {
                        "id": "dirty.m_no_ev",
                        "title": "No Evidence",
                        "summary": "Has traits but zero evidence keys.",
                        "requires_traits": ["t:1"],
                    },
                    {
                        "id": "dirty.m_bad",  # duplicate ID
                        "title": "Leaks",
                        "summary": (
                            "IP 10.20.30.40 path /Users/alice/work key ghp_1234567890abcdefghij1234 "
                            "Traceback (most recent call last):"
                        ),
                        "requires_traits": ["t:1"],
                        "evidence": "some note",
                    },
                    {
                        "id": "dirty.m_other",
                        "title": "Other",
                        "summary": "Clean summary",
                        "requires_traits": ["t:1"],
                        "evidence": "ok",
                        "aliases": ["dirty.m_bad"],  # alias conflicts with canonical ID
                    },
                ],
            },
        )
        _write_json(
            dirty / "index.json",
            {
                "alias_map": {
                    "self.loop": "self.loop",
                    "shared.alias": "dirty.m_other",  # conflicts with dirty.m_bad
                    "cyc.a": "cyc.b",
                    "cyc.b": "cyc.a",
                    "ghost.old": "nonexistent.target",
                }
            },
        )

        ok, errs = kb_mod.kb_lint(dirty)
        assert ok is False
        joined = "\n".join(errs)
        for expected_substr in (
            "entry missing rn_id",
            "principle missing id",
            "domain missing id",
            "topic file must be a JSON object",
            "failed to parse",
            "method entry must be an object",
            "method missing 'id'",
            "duplicate method ID 'dirty.m_bad'",
            "missing title",
            "missing summary",
            "requires_traits must be non-empty list",
            "missing evidence",
            "dangling refnote 'rn.dangling.999'",
            "private IPv4 leaked",
            "home path leaked",
            "credential/key leaked",
            "raw timestamped log dump detected",
            "raw Python traceback dump detected",
            "self-cycle alias",
            "conflicts with canonical ID",
            "conflicting alias 'shared.alias'",
            "alias cycle involving 'cyc.a'",
            "dangling alias 'ghost.old'",
        ):
            assert expected_substr in joined, f"Expected {expected_substr!r} in:\n{joined}"

        # Also test non-list principles.json branch
        bad_p = tmp_path / "kb_bad_p"
        _write_json(bad_p / "principles.json", {"principles": "not-a-list"})
        ok_p, errs_p = kb_mod.kb_lint(bad_p)
        assert ok_p is False
        assert any("expected list under 'principles'" in e for e in errs_p)


# ===========================================================================
# 5a. tools/managed_cluster_exec.py
# ===========================================================================


class TestManagedClusterExecUnit:
    def test_helpers_render_map_nodes_and_ctx_basics(self, tmp_path: Path) -> None:
        dev = mce._dev("n0", 0, 0.0, [], True, True)
        assert set(dev.keys()) == set(mce._DEV_KEYS)

        out_p = tmp_path / "nested" / "receipt.json"
        mce._write_json(out_p, {"ok": True}, "rt1")
        assert json.loads(out_p.read_text("utf-8")) == {"ok": True}

        rendered = mce._render("ssh {node} {cmd}", node="node-0", cmd="echo hi; rm -rf /")
        assert "'echo hi; rm -rf /'" in rendered

        mapped = mce._map_nodes(["n0", "n1", "n2"], lambda n: f"ok:{n}")
        assert mapped == ["ok:n0", "ok:n1", "ok:n2"]

        ctx_c = mce._Ctx(["n0", "n1"], None, dict(os.environ), "rt1", "case1")
        assert ctx_c.cname == "rsi_case1_rt1"
        ctx_nc = mce._Ctx(["n0"], "echo {node} {cmd}", dict(os.environ), "rt1", "")
        assert ctx_nc.cname == "rsi_rt1"
        assert ctx_nc._sh("n0", "uname") == ["bash", "-c", "echo n0 uname"]
        assert ctx_nc._sh("n0", "uname", jump=False) == ["bash", "-c", "uname"]

        # _Ctx.run normal & timeout -> None
        res_ok = ctx_c.run("n0", "printf hello")
        assert res_ok is not None and res_ok.returncode == 0 and res_ok.stdout == "hello"
        assert ctx_c.run("n0", "sleep 5", timeout=0.05) is None

    def test_run_guarded_normal_timeout_reaps_process_group_and_stop_event(
        self, tmp_path: Path
    ) -> None:
        ctx = mce._Ctx(["n0"], None, dict(os.environ), "rt_guard", "case_g")
        stop = threading.Event()

        # Normal quick command
        rc, timed_out = ctx.run_guarded("n0", "exit 0", timeout_s=5.0, grace_s=0.1, stop=stop)
        assert (rc, timed_out) == (0, False)

        # Timeout reaps entire process group including background child process
        pid_file = tmp_path / "child.pid"
        cmd = f"sleep 30 & echo $! > {pid_file}; wait"
        rc_to, was_to = ctx.run_guarded("n0", cmd, timeout_s=0.25, grace_s=0.05, stop=stop)
        assert was_to is True
        assert rc_to != 0
        assert pid_file.is_file()
        child_pid = int(pid_file.read_text("utf-8").strip())
        # Give OS a tiny moment to finalize process table reaping
        deadline = time.monotonic() + 1.0
        alive = True
        while time.monotonic() < deadline:
            try:
                os.kill(child_pid, 0)
            except ProcessLookupError:
                alive = False
                break
            time.sleep(0.02)
        assert alive is False, f"Child process {child_pid} leaked after process-group kill!"

        # Pre-set stop event terminates immediately without timed_out=True
        stop.set()
        rc_int, was_to_int = ctx.run_guarded(
            "n0", "sleep 10", timeout_s=5.0, grace_s=0.05, stop=stop
        )
        assert was_to_int is False
        assert rc_int != 0

    @pytest.mark.parametrize("via_jump", [False, True])
    def test_ssh_delivers_entire_command_to_node(self, tmp_path: Path, via_jump: bool) -> None:
        # Like ssh, rejoin argv after the destination, then run it under that host's shell.
        ssh = tmp_path / "ssh"
        ssh.write_text(
            "#!/bin/sh\n"
            'if [ "$1" = -F ]; then shift 2; fi\n'
            'export SITE="$1"; shift\n'
            'exec /bin/sh -c "$*"\n'
        )
        ssh.chmod(0o700)
        ps = tmp_path / "ps"
        ps.write_text(
            '#!/bin/sh\n[ "$SITE" = target ] || exit 1\necho "99 1 bench --run-tag=$TEST_TAG x,live,y"\n'
        )
        ps.chmod(0o700)
        template = (f"{ssh} relay " if via_jump else "") + f"{ssh} -F config {{node}} {{cmd}}"
        env = dict(os.environ, PATH=f"{tmp_path}:/usr/bin:/bin", TEST_TAG="live-instance")
        ctx = mce._Ctx(["target"], template, env, "live-instance", "case")
        result = ctx.run("target", 'echo "$SITE"; printf \'%s\' "$SITE"')
        assert result.returncode == 0 and result.stdout == "target\ntarget"
        assert ctx.probe_active(None) == (True, True)
        ctx.run_tag = "live"
        assert ctx.probe_active(None) == (False, True)

    def test_pull_logs_cleanup_probe_devices_and_probe_active(self, tmp_path: Path) -> None:
        # 1) Remote jump without pull_tpl -> logs_pulled=False
        remote_ctx = mce._Ctx(["n0"], "bash -c {cmd}", dict(os.environ), "rt_rem", "c1")
        ok_rem, files_rem = remote_ctx.pull_logs(tmp_path / "rem_logs", None, None)
        assert ok_rem is False
        assert files_rem == []

        # 2) Explicit pull_tpl across 2 nodes
        pull_dir = tmp_path / "tpl_logs"
        ok_tpl, files_tpl = remote_ctx.pull_logs(
            pull_dir, None, "touch {log_dir}/{node}_{run_tag}.log"
        )
        assert ok_tpl is True
        assert len(files_tpl) == 1

        # 3) Local glob copy
        src_dir = tmp_path / "src_logs"
        src_dir.mkdir()
        (src_dir / "eng.log").write_text("log line\n", encoding="utf-8")
        local_ctx = mce._Ctx(["n0", "n1"], None, dict(os.environ), "rt_loc", "c1")
        ok_loc, files_loc = local_ctx.pull_logs(tmp_path / "dst_logs", str(src_dir / "*.log"), None)
        assert ok_loc is True
        assert any(f.endswith("eng.log") for f in files_loc)

        # 4) cleanup: None, destructive blocked, normal multi-node, failing rc
        assert local_ctx.cleanup(None) == (True, None)
        c_bad, c_err = local_ctx.cleanup("docker system prune -f")
        assert c_bad is False and c_err is not None and "Destructive cleanup" in c_err
        assert local_ctx.cleanup("echo clean {node} {container_name}") == (True, None)
        c_fail, c_ferr = local_ctx.cleanup("echo err_msg >&2; exit 2")
        assert c_fail is False and c_ferr is not None and "rc=2" in c_ferr

        # 5) probe_devices: empty cmd, empty stdout, non-JSON, non-zero rc, clean JSON, dirty JSON
        devs0, clean0, ok0, h0 = local_ctx.probe_devices(None)
        assert (clean0, ok0, h0) == (False, False, False)
        assert len(devs0) == 2 and devs0[0]["mem_used_mib"] == -1

        _, clean_e, ok_e, _ = local_ctx.probe_devices("printf ''")
        assert (clean_e, ok_e) == (False, False)

        _, clean_nj, ok_nj, _ = local_ctx.probe_devices("echo not-json")
        assert (clean_nj, ok_nj) == (False, False)

        _, clean_nz, ok_nz, _ = local_ctx.probe_devices("exit 1")
        assert (clean_nz, ok_nz) == (False, False)

        clean_json_cmd = """printf '{"devices":[{"device_index":0,"mem_used_mib":0,"active_pids":[],"health_ok":true}]}'"""
        devs_ok, clean_ok, ok_ok, h_ok = local_ctx.probe_devices(clean_json_cmd)
        assert (clean_ok, ok_ok, h_ok) == (True, True, True)
        assert len(devs_ok) == 2 and all(d["clean_verified"] for d in devs_ok)

        dirty_json_cmd = """printf '[{"device_index":0,"mem_used_mib":512,"active_pids":[99],"health_ok":true}]'"""
        devs_d, clean_d, ok_d, h_d = local_ctx.probe_devices(dirty_json_cmd)
        assert (clean_d, ok_d, h_d) == (False, True, True)
        assert devs_d[0]["clean_verified"] is False

        # 6) probe_active: custom JSON/bool/plain/rc modes + default ps/awk mode
        assert local_ctx.probe_active("""printf '{"run_active": true}'""") == (True, True)
        assert local_ctx.probe_active("""printf '{"run_active": false}'""") == (False, True)
        assert local_ctx.probe_active("""printf '{"run_active": false}'; exit 2""") == (
            False,
            False,
        )
        assert local_ctx.probe_active("""printf '{"run_active": false}'; exit 255""") == (
            False,
            False,
        )
        assert local_ctx.probe_active("""printf '{"probe_succeeded": false}'""") == (False, False)
        assert local_ctx.probe_active("exit 2") == (False, False)

        # Default mode: works both on normal hosts and restricted sandboxes where `ps` is blocked
        uniq_tag = f"rsi_probe_uniq_{os.getpid()}_{time.time_ns()}"
        tag_ctx = mce._Ctx(["n0"], None, dict(os.environ), uniq_tag, "c1")
        ps_check = subprocess.run(
            ["ps", "-eo", "pid=,ppid=,args="], capture_output=True, text=True, check=False
        )
        if ps_check.returncode == 0 and ps_check.stdout.strip():
            assert tag_ctx.probe_active(None) == (False, True)
            sleeper = subprocess.Popen(
                [sys.executable, "-c", "import time; time.sleep(15)", uniq_tag],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            try:
                assert tag_ctx.probe_active(None) == (True, True)
            finally:
                sleeper.terminate()
                sleeper.wait(timeout=5)
        else:
            # Restricted sandbox without host `ps`: exercise `_def` deterministically via `run`
            tag_ctx.run = lambda *_a, **_k: subprocess.CompletedProcess(["sh"], 0, "", "")  # type: ignore[method-assign]
            assert tag_ctx.probe_active(None) == (False, True)
            tag_ctx.run = lambda *_a, **_k: subprocess.CompletedProcess(["sh"], 0, "ACTIVE\n", "")  # type: ignore[method-assign]
            assert tag_ctx.probe_active(None) == (True, True)

    def test_main_cli_gates_and_modes(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        monkeypatch.setenv("RSI_ALLOWED_NODES", "node-a,node-b")
        clean_probe = """printf '{"devices":[{"device_index":0,"mem_used_mib":0,"active_pids":[],"health_ok":true}]}'"""

        # Missing --config -> G01 (10)
        err_out = tmp_path / "err_cfg.json"
        assert (
            mce.main(
                [
                    "--config",
                    str(tmp_path / "missing.json"),
                    "--run-tag",
                    "t1",
                    "--out-json",
                    str(err_out),
                ]
            )
            == mce.EXIT_G01
        )
        assert json.loads(err_out.read_text("utf-8"))["gate_code"] == "G01_CASE_SPEC_INVALID"
        capsys.readouterr()

        # Missing --run-tag -> G01 (10)
        monkeypatch.delenv("RSI_RUN_ID", raising=False)
        assert mce.main(["--nodes", "node-a", "--probe-only"]) == mce.EXIT_G01
        capsys.readouterr()

        # Disallowed node -> G08 (12)
        g08_out = tmp_path / "g08.json"
        assert (
            mce.main(
                [
                    "--nodes",
                    "node-evil",
                    "--run-tag",
                    "t1",
                    "--probe-only",
                    "--out-json",
                    str(g08_out),
                ]
            )
            == mce.EXIT_G08
        )
        assert json.loads(g08_out.read_text("utf-8"))["gate_code"] == "G08_NODE_LEASE_VIOLATION"
        capsys.readouterr()

        # Invalid mode combo -> G01 (10)
        assert (
            mce.main(["--nodes", "node-a", "--run-tag", "t1", "--probe-only", "--cmd", "true"])
            == mce.EXIT_G01
        )
        capsys.readouterr()

        # Destructive --cmd -> G11 (12)
        g11_out = tmp_path / "g11_cmd.json"
        rc_g11 = mce.main(
            [
                "--nodes",
                "node-a",
                "--run-tag",
                "t_g11",
                "--cmd",
                "docker container prune -f",
                "--idle-probe-cmd",
                clean_probe,
                "--log-dir",
                str(tmp_path / "logs_g11"),
                "--out-json",
                str(g11_out),
            ]
        )
        assert rc_g11 == mce.EXIT_G11
        assert (
            json.loads(g11_out.read_text("utf-8"))["gate_code"] == "G11_DESTRUCTIVE_CMD_FORBIDDEN"
        )

        # Destructive --cleanup-cmd-template -> G11 (12)
        g11_clean = tmp_path / "g11_cleanup.json"
        rc_g11c = mce.main(
            [
                "--nodes",
                "node-a",
                "--run-tag",
                "t_g11c",
                "--cleanup-only",
                "--cleanup-cmd-template",
                "killall -9 python",
                "--idle-probe-cmd",
                clean_probe,
                "--log-dir",
                str(tmp_path / "logs_g11c"),
                "--out-json",
                str(g11_clean),
            ]
        )
        assert rc_g11c == mce.EXIT_G11
        assert (
            json.loads(g11_clean.read_text("utf-8"))["gate_code"] == "G11_DESTRUCTIVE_CMD_FORBIDDEN"
        )

        # Concurrent multi-node success with --script + clean probe + cleanup
        script = tmp_path / "run_ok.sh"
        script.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        ok_out = tmp_path / "ok_receipt.json"
        rc_ok = mce.main(
            [
                "--nodes",
                "node-a,node-b",
                "--run-tag",
                "t_ok",
                "--script",
                str(script),
                "--cleanup-cmd-template",
                "echo cleanup {node} {run_tag}",
                "--idle-probe-cmd",
                clean_probe,
                "--log-dir",
                str(tmp_path / "logs_ok"),
                "--out-json",
                str(ok_out),
            ]
        )
        assert rc_ok == 0
        rec_ok = json.loads(ok_out.read_text("utf-8"))
        assert rec_ok["all_devices_clean"] is True
        assert rec_ok["logs_pulled"] is True
        assert rec_ok["cleanup_succeeded"] is True
        assert len(rec_ok["postrun_devices"]) == 2

        # Dirty post-run probe -> G12 (13)
        dirty_probe = """printf '{"devices":[{"device_index":0,"mem_used_mib":1024,"active_pids":[42],"health_ok":true}]}'"""
        g12_out = tmp_path / "g12.json"
        rc_g12 = mce.main(
            [
                "--nodes",
                "node-a",
                "--run-tag",
                "t_g12",
                "--cmd",
                "true",
                "--idle-probe-cmd",
                dirty_probe,
                "--log-dir",
                str(tmp_path / "logs_g12"),
                "--out-json",
                str(g12_out),
            ]
        )
        assert rc_g12 == mce.EXIT_G12
        assert json.loads(g12_out.read_text("utf-8"))["gate_code"] == "G12_POSTRUN_DEVICE_NOT_IDLE"

        # --probe-only prints JSON to stdout
        capsys.readouterr()
        rc_po = mce.main(
            [
                "--nodes",
                "node-a",
                "--run-tag",
                "t_po",
                "--probe-only",
                "--idle-probe-cmd",
                clean_probe,
                "--active-probe-cmd",
                """printf '{"run_active": false}'""",
            ]
        )
        assert rc_po == 0
        po_doc = json.loads(capsys.readouterr().out)
        assert po_doc["probe_succeeded"] is True
        assert po_doc["run_active"] is False


# ===========================================================================
# 5b. tools/openai_accuracy_harness.py
# ===========================================================================


class TestOpenaiAccuracyHarnessUnit:
    @pytest.mark.parametrize(
        ("mode", "source", "missing"),
        [
            ("min", "questions", None),
            ("min", "dataset_path", None),
            ("min", "dataset", None),
            ("full", "questions", None),
            ("min", "dataset", "question"),
            ("min", "questions", "candidate"),
            ("min", "questions", "duplicate"),
            ("min", "questions", "baseline"),
            ("full", "questions", "candidate"),
        ],
    )
    def test_locked_questions_and_actual_pairs(self, tmp_path, mode, source, missing):
        ids = ["q1", "q2", "q3", "q4"]
        lock = {
            "full_subset_ids": ids,
            "min_subset_ids": ids[1::2],
            "gold_labels": dict.fromkeys(ids, "42"),
        }
        expected = lock[f"{mode}_subset_ids"]
        rows = [
            {"question_id": qid, "response_text": "Answer: 42", "decode_tokens": 3} for qid in ids
        ]
        dataset = rows[:-1] if missing == "question" else rows
        args = []
        if source == "questions":
            lock["questions"] = dataset
        else:
            path = str(write_jsonl(tmp_path / "dataset.jsonl", dataset))
            if source == "dataset":
                args.extend(["--dataset", path])
            else:
                lock[source] = path
        candidates = [r for r in rows if r["question_id"] in expected]
        if missing == "duplicate":
            candidates.append(candidates[-1] | {"response_text": "wrong"})
        base = write_jsonl(tmp_path / "base.jsonl", rows[:-1] if missing == "baseline" else rows)
        cand = write_jsonl(
            tmp_path / "cand.jsonl", candidates[:-1] if missing == "candidate" else candidates
        )
        out, summary = tmp_path / "out.jsonl", tmp_path / "summary.json"
        rc = oah.main(
            [
                *args,
                "--mode",
                mode,
                "--subset-lock",
                str(_write_json(tmp_path / "lock.json", lock)),
                "--baseline-jsonl",
                str(base),
                "--candidates-jsonl",
                str(cand),
                "--out-jsonl",
                str(out),
                "--out-summary",
                str(summary),
            ]
        )
        result = read_json(summary)
        answered = expected[:-1] if missing in ("candidate", "question", "duplicate") else expected
        assert [r["question_id"] for r in read_jsonl(out)] == answered
        assert result["total_questions"] == len(expected)
        assert result["evaluated_questions"] == result["candidate_correct"] == len(answered)
        assert result["paired_questions"] == len(expected) - int(missing is not None)
        assert result["is_complete"] is (missing is None)
        assert rc == (oah.EXIT_G14 if missing else 0)
        gate = V.verify_paired_accuracy(out, base, lock, {}, is_full=mode == "full")
        assert gate.passed is (missing is None)
        assert (
            result["gate_code"]
            == gate.gate_code
            == (C.G14_ACCURACY_OR_TAU_FAILED if missing else None)
        )

    def test_default_offline_output_cannot_dilute_min_subset(self, tmp_path: Path) -> None:
        lock = build_subset_lock(full_count=8, min_count=4, long_ctx_count=0)
        ids = lock["full_question_ids"]
        base = write_jsonl(
            tmp_path / "base.jsonl", make_accuracy_records(lock, correct_ids=set(ids[:6]))
        )
        rows = make_accuracy_records(lock, correct_ids=set(ids[:2] + ids[4:]))
        for row, key in zip(rows[:2], ("answer", "prediction"), strict=True):
            row[key], row["response_text"] = row["response_text"], "Explanation follows the answer."
        out = tmp_path / "accuracy_min.jsonl"
        assert (
            oah.main(
                [
                    "--subset-lock",
                    str(_write_json(tmp_path / "lock.json", lock)),
                    "--baseline-jsonl",
                    str(base),
                    "--candidates-jsonl",
                    str(write_jsonl(tmp_path / "source.jsonl", rows)),
                    "--out-jsonl",
                    str(out),
                    "--out-summary",
                    str(tmp_path / "summary.json"),
                ]
            )
            == 0
        )
        full = V.verify_paired_accuracy(out, base, lock, {}, is_full=True)
        assert full.passed and full.cand_acc == full.base_acc == 0.75
        minimum = V.verify_paired_accuracy(out, base, lock, {}, is_full=False)
        assert minimum.gate_code == C.G14_ACCURACY_OR_TAU_FAILED
        assert (minimum.base_acc, minimum.cand_acc) == (1.0, 0.5)

    def test_parse_bool_gold_load_dataset_and_grade(self, tmp_path: Path) -> None:
        # _parse_bool
        for truthy in (True, "1", "true", "YES", "y"):
            assert oah._parse_bool(truthy) is True
        for falsy in (False, "0", "false", "No", "n"):
            assert oah._parse_bool(falsy) is False
        with pytest.raises(argparse.ArgumentTypeError):
            oah._parse_bool("maybe")

        # _gold priority
        assert oah._gold({"gold_answer": "A", "answer": "B"}) == "A"
        assert oah._gold({"expected_answer": "C"}) == "C"
        assert oah._gold({}) is None

        # _load_dataset: jsonl lock, list lock, dict lock with gold_labels, dataset_path, --dataset, neither
        def load(dataset, lock):
            errors = []
            questions, count, _ = oah._load_dataset(dataset, lock, "sampled_eval", errors)
            assert not errors and len(questions) == count
            return questions

        jl = write_jsonl(
            tmp_path / "q.jsonl", [{"question_id": "q1", "prompt": "hi", "answer": "42"}]
        )
        assert load(None, jl)[0]["question_id"] == "q1"
        assert load(jl, None)[0]["question_id"] == "q1"

        list_lock = _write_json(tmp_path / "list_lock.json", [{"question_id": "q2", "prompt": "p"}])
        assert load(None, list_lock)[0]["question_id"] == "q2"

        dict_lock = _write_json(
            tmp_path / "dict_lock.json",
            {
                "gold_labels": {"q1": "42", "q2": "99"},
                "questions": [
                    {"question_id": "q1", "prompt": "a"},
                    {"question_id": "q2", "prompt": "b", "expected_answer": "keep_existing"},
                ],
            },
        )
        loaded = load(None, dict_lock)
        assert loaded[0]["gold_answer"] == "42"
        assert loaded[1]["expected_answer"] == "keep_existing"
        assert "gold_answer" not in loaded[1]

        path_lock = _write_json(tmp_path / "path_lock.json", {"dataset_path": str(jl)})
        assert load(None, path_lock)[0]["question_id"] == "q1"

        with pytest.raises(ValueError, match="Either --subset-lock or --dataset"):
            load(None, None)

        # _grade: matches, contradicts gold, non-bool correct, no gold fallback
        viols: list[str] = []
        assert oah._grade(
            {"response_text": "Answer: 42", "correct": True}, "q1", "42", "candidate", viols
        ) == (True, [])
        ok_c, errs_c = oah._grade(
            {"response_text": "Answer: 99", "correct": True}, "q2", "42", "candidate", viols
        )
        assert ok_c is False and len(errs_c) == 1 and "contradictory" in errs_c[0]
        ok_nb, errs_nb = oah._grade({"correct": "yes"}, "q3", None, "candidate", viols)
        assert ok_nb is False and any("non-boolean" in e for e in errs_nb)
        assert oah._grade({"correct": True}, "q4", None, "candidate", []) == (True, [])

    def test_query_http_loopback_and_main_live_http(self, tmp_path: Path) -> None:
        seen_requests: list[tuple[str, dict[str, Any], str | None]] = []

        class _FakeOpenAI(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                seen_requests.append((self.path, payload, self.headers.get("Authorization")))
                prompt = payload["messages"][0]["content"]
                if "bad_json" in prompt:
                    body = b"{invalid"
                else:
                    body = json.dumps(
                        {
                            "choices": [
                                {
                                    "message": {"content": "Final Answer: 42"},
                                    "finish_reason": "stop",
                                    "token_ids": [11, 22, 33],
                                    "accepted_tokens_per_step": [2.0, 3.0],
                                }
                            ],
                            "usage": {"completion_tokens": 3},
                        }
                    ).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        srv = ThreadingHTTPServer(("127.0.0.1", 0), _FakeOpenAI)
        port = int(srv.server_address[1])
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            # Direct _query_http normal + malformed JSON error handling
            ns = argparse.Namespace(
                endpoint=f"http://127.0.0.1:{port}",
                model="neutral-model",
                api_key="test-key",
                ignore_eos=False,
                max_tokens=32,
                timeout_s=5.0,
            )
            r_ok = oah._query_http({"prompt": "What is 6*7?"}, ns)
            assert r_ok["error"] is None
            assert r_ok["response_text"] == "Final Answer: 42"
            assert r_ok["decode_tokens"] == 3
            assert r_ok["raw_token_ids"] == [11, 22, 33]
            assert r_ok["accepted_tokens_per_step"] == [2.0, 3.0]
            assert seen_requests[0][0] == "/v1/chat/completions"
            assert seen_requests[0][2] == "Bearer test-key"

            r_bad = oah._query_http({"prompt": "trigger bad_json"}, ns)
            assert r_bad["error"] is not None
            assert r_bad["finish_reason"] == "error"

            # Full main() live HTTP run with --concurrency 2
            ds = write_jsonl(
                tmp_path / "live_ds.jsonl",
                [
                    {"question_id": "q1", "prompt": "p1", "gold_answer": "42"},
                    {"question_id": "q2", "prompt": "p2", "gold_answer": "42"},
                ],
            )
            out_jl = tmp_path / "live_out.jsonl"
            out_sum = tmp_path / "live_sum.json"
            rc = oah.main(
                [
                    "--dataset",
                    str(ds),
                    "--endpoint",
                    f"http://127.0.0.1:{port}/v1",
                    "--model",
                    "neutral-model",
                    "--concurrency",
                    "2",
                    "--measure-tau",
                    "--out-jsonl",
                    str(out_jl),
                    "--out-summary",
                    str(out_sum),
                ]
            )
            assert rc == 0
            summary = json.loads(out_sum.read_text("utf-8"))
            assert summary["candidate_correct"] == 2
            assert summary["natural_tau_measured"] is True
            assert summary["natural_tau_mean"] == 2.5
            assert summary["is_complete"] is True
        finally:
            srv.shutdown()
            srv.server_close()

    def test_main_measure_tau_no_fabrication_and_gold_contradiction_g14(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        # Missing --endpoint and --candidates-jsonl -> rc=2
        assert (
            oah.main(
                [
                    "--out-jsonl",
                    str(tmp_path / "o.jsonl"),
                    "--out-summary",
                    str(tmp_path / "s.json"),
                ]
            )
            == 2
        )
        capsys.readouterr()

        lock = _write_json(
            tmp_path / "lock.json",
            {
                "questions": [
                    {"question_id": "q1", "gold_answer": "alpha", "is_long_context": True},
                    {"question_id": "q2", "gold_answer": "beta", "context_tokens": 5000},
                ]
            },
        )
        base = write_jsonl(
            tmp_path / "base.jsonl",
            [
                {
                    "question_id": "q1",
                    "response_text": "alpha",
                    "decode_tokens": 10,
                    "raw_token_ids": [1, 2],
                },
                {
                    "question_id": "q2",
                    "response_text": "beta",
                    "decode_tokens": 10,
                    "raw_token_ids": [3, 4],
                },
            ],
        )

        # Case 1: --measure-tau WITHOUT accepted_tokens_per_step MUST NOT fabricate tau from decode_tokens
        cand_no_tau = write_jsonl(
            tmp_path / "cand_no_tau.jsonl",
            [
                {
                    "question_id": "q1",
                    "response_text": "alpha",
                    "decode_tokens": 42,
                    "raw_token_ids": [1, 2],
                    "predicted_answer": "alpha",
                },
                {
                    "question_id": "q2",
                    "response_text": "repeat_loop_token " * 80,
                    "decode_tokens": 80,
                    "raw_token_ids": [9, 9],
                },
            ],
        )
        out_jl1, out_s1 = tmp_path / "out1.jsonl", tmp_path / "sum1.json"
        rc1 = oah.main(
            [
                "--subset-lock",
                str(lock),
                "--baseline-jsonl",
                str(base),
                "--candidates-jsonl",
                str(cand_no_tau),
                "--mode",
                "pixelwise_exact",
                "--measure-tau",
                "--out-jsonl",
                str(out_jl1),
                "--out-summary",
                str(out_s1),
            ]
        )
        assert rc1 == 0
        s1 = json.loads(out_s1.read_text("utf-8"))
        assert s1["natural_tau_measured"] is False
        assert s1["natural_tau"] is None
        assert s1["natural_tau_mean"] is None
        assert s1["long_context_total"] == 2
        assert s1["long_context_net_loss"] == 1
        assert s1["zlib_new_repetitions"] == 1
        assert s1["pixelwise_mismatches"] == 1
        assert s1["gate_code"] is None

        # Case 2: Contradictory claimed correct=True vs gold answer triggers G14 (EXIT_G14 = 13)
        cand_cheat = write_jsonl(
            tmp_path / "cand_cheat.jsonl",
            [
                {
                    "question_id": "q1",
                    "response_text": "wrong_ans",
                    "correct": True,
                    "decode_tokens": 8,
                },
                {"question_id": "q2", "response_text": "beta", "correct": True, "decode_tokens": 8},
            ],
        )
        out_jl2, out_s2 = tmp_path / "out2.jsonl", tmp_path / "sum2.json"
        rc2 = oah.main(
            [
                "--subset-lock",
                str(lock),
                "--candidates-jsonl",
                str(cand_cheat),
                "--out-jsonl",
                str(out_jl2),
                "--out-summary",
                str(out_s2),
            ]
        )
        assert rc2 == oah.EXIT_G14
        s2 = json.loads(out_s2.read_text("utf-8"))
        assert s2["gate_code"] == "G14_ACCURACY_OR_TAU_FAILED"
        assert any("contradictory" in v for v in s2["violations"])
        assert s2["candidate_correct"] == 1


# ===========================================================================
# 5c. tools/replay_aiperf_trace.py
# ===========================================================================


class TestReplayAiperfTraceUnit:
    def test_reference_cache_is_token_weighted_and_independent_of_cold_replay(
        self, tmp_path: Path
    ) -> None:
        def request(phase: str, prompt: int, cached: int) -> dict[str, Any]:
            return {
                "metadata": {"benchmark_phase": phase, "conversation_id": "session"},
                "metrics": {
                    "usage_prompt_tokens": {"value": prompt, "unit": "tokens"},
                    "usage_prompt_cache_read_tokens": {"value": cached, "unit": "tokens"},
                },
            }

        warm = request("warmup", 80, 0)
        first = request("profiling", 96, 80)
        second = request("profiling", 16, 0)
        failed = request("profiling", 64, 64)
        failed["metadata"]["was_cancelled"] = True
        output = tmp_path / "summary.json"

        def analyze():
            trace = write_jsonl(tmp_path / "trace.jsonl", [warm, first, second, failed])
            assert (
                rat.main(
                    [
                        "--trace",
                        str(trace),
                        "--time-unit",
                        "auto",
                        "--block-size",
                        "16",
                        "--out",
                        str(output),
                    ]
                )
                == 0
            )
            return read_json(output)

        result = analyze()
        assert result["total_requests"] == 2
        observed = result["reference_cache"]
        assert observed["warmup_request_count"] == 1
        assert observed["hit_rate"] == pytest.approx(80 / 112)
        assert observed["miss_tokens"] == 32
        assert observed["uncached_miss_len_quantiles"]["max"] == 16
        assert result["cold_cache_estimate"]["hit_tokens"] == 16
        assert result["cold_cache_estimate"]["miss_tokens"] == 96
        del second["metrics"]["usage_prompt_cache_read_tokens"]
        partial = analyze()
        assert partial["reference_cache"]["observed_requests"] == 1
        assert partial["reference_cache"]["hit_rate"] is None
        assert partial["cold_cache_estimate"] == result["cold_cache_estimate"]

        # Raw tool output is a starting point, not the Sizing handoff. Incomplete
        # counters are valid if the reference hit rate remains unknown.
        spec = {"case_id": "trace", "benchmark": {"trace_path": str(tmp_path / "trace.jsonl")}}
        assert "observed_supply" in sizing.replay_errors(result, spec)
        extra = workload_inputs()
        extra["joint_distributions"] = {"reason": "Missing turn IDs", "scope": "marginals"}
        extra["observed_supply"] = {
            "window_s": 4,
            "in_flight": 1,
            "waiting_first_token": 0.25,
            "after_first_token": 0.75,
            "issued_per_s": 0.5,
            "completed_per_s": 0.5,
            "idle_s": 0,
            "unfinished_requests": 0,
        }
        assert not sizing.replay_errors(result | extra, spec)
        assert not sizing.replay_errors(partial | extra, spec)
        obs = extra["observed_supply"]
        for inconsistent in (
            {"in_flight": 0.5},
            {"after_first_token": 0},
            {"unfinished_requests": 3},
        ):
            doc = result | extra | {"observed_supply": obs | inconsistent}
            assert any("observed_supply" in e for e in sizing.replay_errors(doc, spec))
        partial["reference_cache"]["hit_rate"] = 0
        assert sizing.replay_errors(partial | extra, spec)
        extra["conditional_supply"] = {"reason": ""}
        assert sizing.replay_errors(result | extra, spec)

    def test_quantiles_pick_resolve_sid_phase_and_walk_radix_three_sources(self) -> None:
        # _quantiles
        assert rat._quantiles([]) == {"p50": 0.0, "p90": 0.0, "p99": 0.0, "max": 0.0}
        q = rat._quantiles([10, 20, 30, 40, 50])
        assert q == {"max": 50.0, "p50": 30.0, "p90": 46.0, "p99": 49.6}

        # _pick
        assert rat._pick(({"a": None}, {"a": 5, "b": 9}), ("a", "b")) == 5
        assert rat._pick(({},), ("missing",)) is None

        # _resolve_sid
        assert rat._resolve_sid(({"session_id": " s1 "},)) == "s1"
        assert rat._resolve_sid(({"chat_id": 7},)) == "7"
        assert rat._resolve_sid(({"session_num": 3},)) == "session_3"
        assert rat._resolve_sid(({},)) is None

        assert rat._request_phase({"metadata": {"cancellation_time_ns": 123}}, 0) is None
        assert rat._request_phase({"metadata": {"benchmark_phase": "warmup"}}, 0) == "warmup"
        assert rat._request_phase({"status": "failed"}, 0) is None
        assert rat._request_phase({"error": "timeout"}, 0) is None
        assert rat._request_phase({"was_cancelled": True}, 0) is None
        assert rat._request_phase({"status": "ok"}, 0) == "profiling"

        # _walk_radix across all 3 block key sources: block_hashes, prompt_token_ids, session_id+extra
        radix: dict[Any, Any] = {}
        assert rat._walk_radix(radix, [("h", "b0"), ("h", "b1")], []) == 0
        assert rat._walk_radix(radix, [("h", "b0"), ("h", "b1"), ("h", "b2")], []) == 2
        assert rat._walk_radix(radix, [("t", (1, 2)), ("t", (3, 4))], []) == 0
        assert rat._walk_radix(radix, [("t", (1, 2)), ("t", (9, 9))], []) == 1
        # Session multi-turn reuse: turn 1 inserts extra output block ("s", "chat1", 2)
        assert (
            rat._walk_radix(radix, [("s", "chat1", 0), ("s", "chat1", 1)], [("s", "chat1", 2)]) == 0
        )
        assert (
            rat._walk_radix(radix, [("s", "chat1", 0), ("s", "chat1", 1), ("s", "chat1", 2)], [])
            == 3
        )

    def test_parse_record_and_main_nested_aiperf_and_flat_unit_missing(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        # _parse_record error branches
        with pytest.raises(rat._TraceError) as e_inv:
            rat._request_phase({"aiperf_version": "0.13"}, 0)
        assert "invalid" in e_inv.value.payload["error"]

        with pytest.raises(rat._TraceError) as e_unit:
            rat._parse_record({"input_tokens": 32, "arrival_offset": 1}, 1, "auto", 16, 1.0, [None])
        assert e_unit.value.payload["error_code"] == "SCHEMA_UNIT_MISSING"

        with pytest.raises(rat._TraceError) as e_conf:
            rat._parse_record({"unit": "ms", "input_tokens": 32}, 2, "s", 16, 1.0, [None])
        assert e_conf.value.payload["error_code"] == "TIME_UNIT_CONFLICT"

        with pytest.raises(rat._TraceError) as e_neg:
            rat._parse_record({"unit": "s", "input_tokens": -5}, 3, "s", 16, 1.0, [None])
        assert "negative" in e_neg.value.payload["error"]

        with pytest.raises(rat._TraceError) as e_missing_in:
            rat._parse_record(
                {
                    "metadata": {"benchmark_phase": "profiling", "request_start_ns": 100},
                    "metrics": {},
                },
                4,
                "auto",
                16,
                1.0,
                [None],
            )
        assert "missing input_sequence_length" in e_missing_in.value.payload["error"]

        # Real nested AIPerf trace with warmup + cancelled + 3 profiling records covering all 3 block sources
        trace_path = write_jsonl(
            tmp_path / "aiperf_nested.jsonl",
            [
                {
                    "metadata": {"benchmark_phase": "warmup", "request_start_ns": 1_000_000_000},
                    "metrics": {
                        "input_sequence_length": {"value": 32},
                        "output_sequence_length": {"value": 8},
                    },
                },
                {
                    "metadata": {
                        "benchmark_phase": "profiling",
                        "request_start_ns": 1_500_000_000,
                        "cancellation_time_ns": 1_600_000_000,
                    },
                    "metrics": {
                        "input_sequence_length": {"value": 32},
                        "output_sequence_length": {"value": 8},
                    },
                },
                {
                    "request_id": "r_sess_1",
                    "metadata": {
                        "benchmark_phase": "profiling",
                        "request_start_ns": 2_000_000_000,
                        "session_id": "sessA",
                    },
                    "metrics": {
                        "input_sequence_length": {"value": 32},
                        "output_sequence_length": {"value": 16},
                    },
                },
                {
                    "request_id": "r_sess_2",
                    "metadata": {
                        "benchmark_phase": "profiling",
                        "request_start_ns": 3_500_000_000,
                        "session_id": "sessA",
                    },
                    "metrics": {
                        "input_sequence_length": {"value": 48},
                        "output_sequence_length": {"value": 16},
                    },
                },
                {
                    "request_id": "r_tok_1",
                    "prompt_token_ids": [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
                    "metadata": {"benchmark_phase": "profiling", "request_start_ns": 4_000_000_000},
                    "metrics": {
                        "input_sequence_length": {"value": 16},
                        "output_sequence_length": {"value": 4},
                    },
                },
                {
                    "request_id": "r_hash_1",
                    "block_hashes": ["h0", "h1"],
                    "metadata": {"benchmark_phase": "profiling", "request_start_ns": 5_000_000_000},
                    "metrics": {
                        "input_sequence_length": {"value": 32},
                        "output_sequence_length": {"value": 4},
                    },
                },
                {
                    "request_id": "r_hash_2",
                    "block_hashes": ["h0", "h2"],
                    "metadata": {"benchmark_phase": "profiling", "request_start_ns": 6_000_000_000},
                    "metrics": {
                        "input_sequence_length": {"value": 32},
                        "output_sequence_length": {"value": 4},
                    },
                },
            ],
        )
        out_json = tmp_path / "trace_summary.json"
        replay_jl = tmp_path / "replay.jsonl"
        rc = rat.main(
            [
                "--trace",
                str(trace_path),
                "--time-unit",
                "auto",
                "--block-size",
                "16",
                "--scale",
                "0.5",
                "--out",
                str(out_json),
                "--emit-replay-jsonl",
                str(replay_jl),
                "--run-tag",
                "rt_trace",
            ]
        )
        assert rc == 0
        summary = json.loads(out_json.read_text("utf-8"))
        assert summary["detected_time_unit"] == "ns"
        assert summary["total_requests"] == 5
        # Span: (6e9 - 2e9) * 1e-9 * 0.5 = 2.0s
        assert summary["normalized_duration_s"] == 2.0
        # Hits: r_sess_2 matches 3*16=48 tokens; r_hash_2 matches 1*16=16 tokens -> 64 / 160 = 0.4
        assert summary["cold_cache_estimate"]["hit_tokens"] == 64
        assert summary["cold_cache_estimate"]["hit_rate"] == 0.4
        assert summary["reference_cache"]["hit_rate"] is None
        replay_rows = [
            json.loads(ln) for ln in replay_jl.read_text("utf-8").splitlines() if ln.strip()
        ]
        assert len(replay_rows) == 5
        assert replay_rows[0] == {
            "request_id": "r_sess_1",
            "arrival_offset_s": 0.0,
            "input_tokens": 32,
            "output_tokens": 16,
            "session_id": "sessA",
        }
        assert replay_rows[-1]["arrival_offset_s"] == 2.0

        # Flat trace missing unit with --time-unit auto -> rc=2 & SCHEMA_UNIT_MISSING
        bad_flat = write_jsonl(
            tmp_path / "bad_flat.jsonl", [{"input_tokens": 32, "output_tokens": 8}]
        )
        rc_bad = rat.main(
            [
                "--trace",
                str(bad_flat),
                "--time-unit",
                "auto",
                "--block-size",
                "16",
                "--out",
                str(tmp_path / "bad_out.json"),
            ]
        )
        assert rc_bad == 2
        assert json.loads(capsys.readouterr().err)["error_code"] == "SCHEMA_UNIT_MISSING"

        # Invalid CLI args: block_size <= 0 -> rc=2
        assert (
            rat.main(
                [
                    "--trace",
                    str(trace_path),
                    "--time-unit",
                    "auto",
                    "--block-size",
                    "0",
                    "--out",
                    str(tmp_path / "z.json"),
                ]
            )
            == 2
        )
        capsys.readouterr()


# ===========================================================================
# 5d. tools/timeline_clean_pdl.py
# ===========================================================================


class TestTimelineCleanPdlUnit:
    def test_merge_subtract_quantiles_load_records_and_collect_latencies(
        self, tmp_path: Path
    ) -> None:
        # _merge: drops degenerate, merges overlapping & touching intervals
        assert tcp._merge([]) == []
        assert tcp._merge(
            [(5.0, 5.0), (10.0, 2.0), (0.0, 4.0), (4.0, 6.0), (5.0, 8.0), (12.0, 15.0)]
        ) == [
            (0.0, 8.0),
            (12.0, 15.0),
        ]

        # _subtract: middle punch-out, partial left/right overlap, untouched interval
        base = [(0.0, 10.0), (20.0, 30.0), (40.0, 50.0)]
        cover = [(2.0, 5.0), (8.0, 25.0)]
        assert tcp._subtract(base, cover) == [(0.0, 2.0), (5.0, 8.0), (25.0, 30.0), (40.0, 50.0)]
        assert tcp._subtract([(0.0, 5.0)], []) == [(0.0, 5.0)]

        # _quantiles_ms
        assert tcp._quantiles_ms([]) is None
        q = tcp._quantiles_ms([10.0, 20.0, 30.0, 40.0])
        assert q == {"max": 40.0, "p50": 25.0, "p90": 37.0, "p99": 39.7}

        # _load_records: jsonl, json list, json dict with events+unit, directory, missing
        in_dir = tmp_path / "tl_in"
        write_jsonl(in_dir / "a.jsonl", [{"unit": "ms", "start": 0, "end": 10}])
        _write_json(in_dir / "b.json", [{"unit": "ms", "start": 10, "end": 20}])
        _write_json(
            in_dir / "c.json",
            {"unit": "us", "events": [{"ts": 0, "dur": 1000, "category": "nccl"}]},
        )
        _write_json(in_dir / "d.json", {"unit": "s", "start": 1, "end": 2})

        recs = tcp._load_records(in_dir)
        assert len(recs) == 4
        assert recs[2] == ({"ts": 0, "dur": 1000, "category": "nccl"}, "us")
        assert len(tcp._load_records(in_dir / "a.jsonl")) == 1
        with pytest.raises(FileNotFoundError):
            tcp._load_records(tmp_path / "no_such_dir")

        # _collect_latencies: suffixed units, unsuffixed scale, list, ignores bool/NaN/Inf
        bucket: dict[str, list[float]] = {"ttft_ms": [], "tpot_ms": [], "itl_ms": []}
        tcp._collect_latencies(
            {
                "ttft_s": 0.25,
                "tpot_us": [15000, True, float("nan"), float("inf")],
                "inter_token_latency": 12.0,
            },
            scale=1.0,
            bucket=bucket,
        )
        assert bucket["ttft_ms"] == [250.0]
        assert bucket["tpot_ms"] == [15.0]
        assert bucket["itl_ms"] == [12.0]

    def test_main_cli_exposed_comm_latencies_errors_and_overtrim(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        # Invalid --device-count <= 0 -> rc=2
        assert (
            tcp.main(
                ["--input", str(tmp_path), "--out", str(tmp_path / "x.json"), "--device-count", "0"]
            )
            == 2
        )
        capsys.readouterr()

        # Missing unit -> rc=2 & SCHEMA_UNIT_MISSING
        no_unit = write_jsonl(tmp_path / "no_unit.jsonl", [{"start": 0, "end": 10}])
        assert tcp.main(["--input", str(no_unit), "--out", str(tmp_path / "nu.json")]) == 2
        assert json.loads(capsys.readouterr().err)["error_code"] == "SCHEMA_UNIT_MISSING"

        # Full multi-stream timeline:
        # Span [0, 100] ms:
        # - compute: [0, 40] -> 40 ms
        # - memory (memcpy): [30, 50] -> 20 ms
        # - comm (nccl): [20, 70] -> overlapped by compute+memory on [20, 50], exposed on [50, 70] = 20 ms
        # - compute: [90, 100] -> +10 ms (total compute = 50 ms)
        # - active union = [0, 70] U [90, 100] = 80 ms, idle_gap = [70, 90] = 20 ms
        trace = write_jsonl(
            tmp_path / "multi_stream.jsonl",
            [
                {
                    "unit": "ms",
                    "start": 0,
                    "end": 40,
                    "category": "compute",
                    "ttft_ms": 100.0,
                    "tpot_ms": 10.0,
                    "itl_ms": 8.0,
                    "output_tokens": 40,
                },
                {
                    "unit": "ms",
                    "ts": 30,
                    "dur": 20,
                    "lane": "memcpy",
                    "ttft_ms": 200.0,
                    "tpot_ms": 20.0,
                    "itl_ms": 16.0,
                    "completion_tokens": 60,
                },
                {"unit": "ms", "start": 20, "end": 70, "category": "nccl"},
                {"unit": "ms", "start": 90, "end": 100, "category": "compute", "error": "oom"},
            ],
        )
        out_p = tmp_path / "timeline_out.json"
        rc = tcp.main(
            [
                "--input",
                str(trace),
                "--out",
                str(out_p),
                "--device-count",
                "4",
                "--run-tag",
                "rt_tl",
            ]
        )
        assert rc == 0
        doc = json.loads(out_p.read_text("utf-8"))
        assert doc["total_span_ms"] == 100.0
        assert doc["active_union_ms"] == 80.0
        assert doc["compute_ms"] == 50.0
        assert doc["memory_ms"] == 20.0
        assert doc["comm_exposed_ms"] == 20.0
        assert doc["idle_gap_ms"] == 20.0
        assert doc["ratios"]["comm_exposed"] == 0.2
        assert doc["ratios"]["idle_gap"] == 0.2
        assert doc["physical_device_count"] == 4
        assert doc["valid_request_count"] == 2
        assert doc["error_request_count"] == 1
        # 100 tokens over 0.1s = 1000 tok/s total, 250 tok/s per device
        assert math.isclose(doc["system_throughput_tok_s"], 1000.0, rel_tol=1e-6)
        assert math.isclose(doc["per_device_throughput_tok_s"], 250.0, rel_tol=1e-6)
        assert doc["latency_quantiles_ms"]["ttft_ms"]["p50"] == 150.0
        assert doc["latency_quantiles_ms"]["tpot_ms"]["max"] == 20.0
        assert doc["latency_quantiles_ms"]["itl_ms"]["p50"] == 12.0
        assert doc["unit_map"]["comm_exposed_ms"] == "ms"
        assert doc["unit_map"]["per_device_throughput_tok_s"] == "tok/s"

        # Over-trimmed window emits trimmed_window_empty anomaly
        out_trim = tmp_path / "trimmed.json"
        rc_trim = tcp.main(
            [
                "--input",
                str(trace),
                "--out",
                str(out_trim),
                "--trim-head-s",
                "0.08",
                "--trim-tail-s",
                "0.08",
            ]
        )
        assert rc_trim == 0
        tdoc = json.loads(out_trim.read_text("utf-8"))
        assert tdoc["total_span_ms"] == 0.0
        assert "trimmed_window_empty" in tdoc["timeline_anomalies"]


# ===========================================================================
# 6. rsi/hooks_guard.py (all 15 remaining helper & CLI entrypoint functions)
# ===========================================================================


class TestHooksGuardRemainingUnit:
    def test_temp_roots_and_s1_e2e_new_frozen_base(self, tmp_path: Path) -> None:
        roots = HG._temp_roots()
        assert len(roots) >= 2
        assert Path("/tmp") in roots
        assert Path("/tmp").resolve(strict=False) in roots
        assert len(roots) == len(set(roots))

        fb = tmp_path / "frozen_base.jsonl"
        assert HG._is_s1_e2e_new_frozen_base(fb, role=C.ROLE_E2E, stage=C.S1_PREPARE) is True
        assert (
            HG._is_s1_e2e_new_frozen_base(
                tmp_path / "FROZEN_BASE.JSONL", role=C.ROLE_E2E, stage=C.S1_PREPARE
            )
            is True
        )
        assert HG._is_s1_e2e_new_frozen_base(fb, role=C.ROLE_WORKER, stage=C.S1_PREPARE) is False
        assert HG._is_s1_e2e_new_frozen_base(fb, role=C.ROLE_E2E, stage=C.S2_OPTIMIZE) is False
        assert (
            HG._is_s1_e2e_new_frozen_base(
                tmp_path / "case_spec.json", role=C.ROLE_E2E, stage=C.S1_PREPARE
            )
            is False
        )

        # Existing regular file must be rejected
        fb.write_text('{"question_id":"q1"}\n', encoding="utf-8")
        assert HG._is_s1_e2e_new_frozen_base(fb, role=C.ROLE_E2E, stage=C.S1_PREPARE) is False

        # Dangling symlink must also be rejected
        sym_fb = tmp_path / "sub" / "frozen_base.jsonl"
        sym_fb.parent.mkdir()
        sym_fb.symlink_to(tmp_path / "nonexistent_target.jsonl")
        assert HG._is_s1_e2e_new_frozen_base(sym_fb, role=C.ROLE_E2E, stage=C.S1_PREPARE) is False

    def test_shell_parsing_unwrap_pos_ssh_and_extract_nodes(self) -> None:
        # _split_segments
        assert HG._split_segments("   ") == []
        assert HG._split_segments(["echo", "a", "&&", "ls", "-l"]) == [["echo", "a"], ["ls", "-l"]]
        assert HG._split_segments("(echo hi; true) | cat && false || echo ok") == [
            ["echo", "hi"],
            ["true"],
            ["cat"],
            ["false"],
            ["echo", "ok"],
        ]
        # Unclosed quote falls back cleanly to raw.split()
        assert HG._split_segments("echo 'unclosed && ls") == [["echo", "'unclosed"], ["ls"]]

        # _strip_redirs
        clean, reads, writes = HG._strip_redirs(
            [
                "cmd",
                "1",
                ">",
                "out1.log",
                "2>>",
                "err.log",
                "<",
                "in1.txt",
                ">out2.log",
                "<in2.txt",
                "2>&1",
                "--flag",
            ]
        )
        assert clean == ["cmd", "--flag"]
        assert reads == ["in1.txt", "in2.txt"]
        assert writes == ["out1.log", "err.log", "out2.log"]

        # _unwrap_head (env vars + sudo/env/timeout wrappers)
        assert HG._unwrap_head([]) == ("", [])
        cmd, args = HG._unwrap_head(
            [
                "FOO=1",
                "sudo",
                "-u",
                "root",
                "env",
                "BAR=2",
                "timeout",
                "--signal=KILL",
                "30",
                "/usr/bin/docker",
                "ps",
                "-a",
            ]
        )
        assert cmd == "docker"
        assert args == ["ps", "-a"]

        # _parse_pos
        assert HG._parse_pos(["-u", "alice", "-f", "pat1", "--", "-literal", "pat2"], {"-u"}) == [
            "pat1",
            "-literal",
            "pat2",
        ]

        # _ssh_host_cmd
        assert HG._ssh_host_cmd(["-p", "2222", "-i", "/id", "ops@node-01", "uptime", "-p"]) == (
            "node-01",
            ["uptime", "-p"],
        )
        assert HG._ssh_host_cmd(["--", "node-02", "echo", "ok"]) == ("node-02", ["echo", "ok"])
        assert HG._ssh_host_cmd(["-V"]) == (None, [])

        # _extract_nodes
        assert HG._extract_nodes([]) == (False, [])
        assert HG._extract_nodes(["echo", "local"]) == (False, [])
        assert HG._extract_nodes(["ssh", "-p", "22", "ops@node-a", "hostname"]) == (
            True,
            ["node-a"],
        )
        assert HG._extract_nodes(["scp", "a.txt", "ops@node-b:/tmp/a.txt"]) == (True, ["node-b"])
        assert HG._extract_nodes(["srun", "-w", "node-c,node-d", "nvidia-smi"]) == (
            True,
            ["node-c", "node-d"],
        )
        assert HG._extract_nodes(
            ["python3", "tools/managed_cluster_exec.py", "--nodes=node-e,node-f"]
        ) == (True, ["node-e", "node-f"])

    def test_check_kill_args_and_destructive_command(self) -> None:
        # _check_kill_args: POSIX numeric PID allowed; negative/0/missing blocked with G11
        assert HG._check_kill_args("kill", ["12345"]).allowed is True
        assert HG._check_kill_args("kill", ["-9", "12345", "67890"]).allowed is True
        assert HG._check_kill_args("kill", ["-s", "TERM", "--", "42"]).allowed is True
        for bad_kill in (["-9", "-1"], ["0"], ["-9"]):
            dec = HG._check_kill_args("kill", bad_kill)
            assert dec.allowed is False
            assert dec.gate_code == C.G11_DESTRUCTIVE_CMD_FORBIDDEN

        # pkill / killall scoping
        assert HG._check_kill_args("pkill", ["-f", "rsi_case1_t01"]).allowed is True
        assert HG._check_kill_args("killall", ["rsi_engine_worker"]).allowed is True
        for bad_cmd, bad_args in (
            ("pkill", ["-f", "python"]),
            ("pkill", ["-f", "rsi_ok|unscoped"]),
            ("pkill", ["--run-tag=rsi_fake", "python"]),
            ("killall", ["-u", "root"]),
        ):
            dec = HG._check_kill_args(bad_cmd, bad_args)
            assert dec.allowed is False
            assert dec.gate_code == C.G11_DESTRUCTIVE_CMD_FORBIDDEN

        # check_destructive_command
        assert HG.check_destructive_command([]).allowed is True
        assert HG.check_destructive_command(["kill", "12345"]).allowed is True
        assert HG.check_destructive_command(
            ["docker", "run", "--rm", "img", "echo", "prune"]
        ).allowed
        assert HG.check_destructive_command(
            ["python3", "tools/managed_cluster_exec.py", "--cleanup-only", "--run-tag", "rsi_t1"]
        ).allowed
        assert (
            HG.check_destructive_command(
                ["echo", "x", ">", "frozen_base.jsonl"], allow_new_frozen_base=True
            ).allowed
            is True
        )

        for bad_argv in (
            ["kill", "-9", "-1"],
            ["docker", "system", "prune", "-f"],
            ["podman", "container", "prune"],
            ["pkill", "-f", "vllm"],
            ["fuser", "-km", "/mnt/data"],
            ["python3", "tools/managed_cluster_exec.py", "--cleanup-only"],
            ["rm", "-rf", "/"],
            ["rm", "-f", "case_spec.json"],
            ["rm", "-rf", "/tmp/x/rsi_seals/abc"],
            ["echo", "x", ">", "loop_state.json"],
            ["echo", "x", ">", "frozen_base.jsonl"],
            ["bash", "-c", "docker system prune -f"],
            ["ssh", "node-a", "kill -9 -1"],
        ):
            dec = HG.check_destructive_command(bad_argv)
            assert dec.allowed is False, f"Expected G11 block for {bad_argv!r}"
            assert dec.gate_code == C.G11_DESTRUCTIVE_CMD_FORBIDDEN

    def test_resolve_redir_target_and_inspect_segments(
        self, repo_root: Path, case_dir: Path, seal_root: Path
    ) -> None:
        wt1 = case_dir / "wt_t1"
        wt2 = case_dir / "wt_t2"
        wt1.mkdir(parents=True, exist_ok=True)
        wt2.mkdir(parents=True, exist_ok=True)
        (case_dir / "case_spec.json").write_text("{}\n", encoding="utf-8")
        (seal_root / "inst1").mkdir(parents=True, exist_ok=True)
        (seal_root / "inst1" / ".hmac.key").write_text("secret", encoding="utf-8")
        (seal_root / "inst1" / "architect_notes.md").write_text("notes", encoding="utf-8")

        ctx = {
            "role": C.ROLE_WORKER,
            "tier": C.TIER_MEDIUM,
            "stage": C.S2_OPTIMIZE,
            "task_id": "t1",
            "case_dir": case_dir,
            "repo_root": repo_root,
            "seal_root": seal_root,
            "worktree": wt1,
        }

        # _resolve_redir_target
        assert HG._resolve_redir_target("/abs/file.txt", cwd=wt1, ctx=ctx) == "/abs/file.txt"
        assert HG._resolve_redir_target("cases/c1/x.txt", cwd=wt1, ctx=ctx) == "cases/c1/x.txt"
        assert HG._resolve_redir_target("out.log", cwd=wt1, ctx=ctx) == str(
            (wt1 / "out.log").resolve(strict=False)
        )

        # Redirection writing protected file -> G05
        d_prot = HG._inspect_segments(
            HG._split_segments("echo tamper > case_spec.json"), cwd=case_dir, ctx=ctx
        )
        assert d_prot.allowed is False
        assert d_prot.gate_code == C.G05_PROTECTED_FILE_WRITE

        # Cross-worktree redirection -> G09
        d_wt = HG._inspect_segments(
            HG._split_segments("echo bad > ../wt_t2/patch.py"), cwd=wt1, ctx=ctx
        )
        assert d_wt.allowed is False
        assert d_wt.gate_code == C.G09_WORKTREE_CROSS_WRITE

        # Reading rsi/*.py is allowed; writing to /dev/null is allowed
        d_read_rsi = HG._inspect_segments(
            HG._split_segments(f"cat {repo_root / 'rsi' / 'hooks_guard.py'} > /dev/null"),
            cwd=wt1,
            ctx=ctx,
        )
        assert d_read_rsi.allowed is True

        # Reading external seal_root -> G06; non-architect reading architect_notes.md -> G07
        d_seal = HG._inspect_segments(
            HG._split_segments(f"cat {seal_root / 'inst1' / '.hmac.key'}"),
            cwd=wt1,
            ctx=ctx,
        )
        assert d_seal.allowed is False
        assert d_seal.gate_code == C.G06_KERNEL_SOURCE_READ_BLOCKED

        d_arch_note = HG._inspect_segments(
            HG._split_segments(f"cat {seal_root / 'inst1' / 'architect_notes.md'}"),
            cwd=wt1,
            ctx=ctx,
        )
        assert d_arch_note.allowed is False
        assert d_arch_note.gate_code == C.G07_ARCH_NOTE_ISOLATION

        # Subagent invoking forbidden rsi CLI subcommands
        d_cli_arch = HG._inspect_segments(
            HG._split_segments("python3 -m rsi arch-note --case c1"), cwd=wt1, ctx=ctx
        )
        assert (d_cli_arch.allowed, d_cli_arch.gate_code) == (False, C.G07_ARCH_NOTE_ISOLATION)

        d_cli_stop = HG._inspect_segments(
            HG._split_segments("python3 -m rsi stop --case c1"), cwd=wt1, ctx=ctx
        )
        assert (d_cli_stop.allowed, d_cli_stop.gate_code) == (False, C.G05_PROTECTED_FILE_WRITE)

        d_cli_nest = HG._inspect_segments(
            HG._split_segments("python3 -m rsi run-daemon --case c1"), cwd=wt1, ctx=ctx
        )
        assert (d_cli_nest.allowed, d_cli_nest.gate_code) == (False, C.G10_SUBAGENT_NESTING_BLOCKED)

        # Worker rm targeting foreign worktree -> G09
        d_rm_wt = HG._inspect_segments(
            HG._split_segments("rm -f ../wt_t2/other.py"), cwd=wt1, ctx=ctx
        )
        assert (d_rm_wt.allowed, d_rm_wt.gate_code) == (False, C.G09_WORKTREE_CROSS_WRITE)

    def test_install_pretooluse_hook_config_idempotent_and_symlink_blocked(
        self, tmp_path: Path, repo_root: Path
    ) -> None:
        target = tmp_path / "workspace"
        target.mkdir()
        # Seed pre-existing custom hook to verify preservation alongside idempotent RSI hook install
        cfg_path = target / ".devin" / "config.json"
        _write_json(
            cfg_path,
            {
                "version": 1,
                "hooks": {
                    "PreToolUse": [
                        {
                            "matcher": "custom",
                            "hooks": [{"type": "command", "command": "echo custom"}],
                        }
                    ]
                },
            },
        )
        out1 = HG.install_pretooluse_hook_config(target, repo_root)
        out2 = HG.install_pretooluse_hook_config(target, repo_root)
        assert out1 == out2 == cfg_path.resolve()
        doc = json.loads(cfg_path.read_text(encoding="utf-8"))
        assert doc["version"] == 1
        pre = doc["hooks"]["PreToolUse"]
        assert len(pre) == 2
        assert pre[0]["matcher"] == "custom"
        rsi_entries = [
            it
            for it in pre
            if any("rsi.hooks_guard" in str(h.get("command", "")) for h in it.get("hooks", []))
        ]
        assert len(rsi_entries) == 1
        assert f"--repo-root {repo_root.resolve()}" in rsi_entries[0]["hooks"][0]["command"]

        # Symlinked .devin directory rejected with G04
        sym_ws = tmp_path / "sym_ws"
        sym_ws.mkdir()
        real_devin = tmp_path / "real_devin"
        real_devin.mkdir()
        (sym_ws / ".devin").symlink_to(real_devin)
        with pytest.raises(C.GateError) as exc_info:
            HG.install_pretooluse_hook_config(sym_ws, repo_root)
        assert exc_info.value.gate_code == C.G04_PATH_BOUNDS_OR_SYMLINK

    def test_hooks_guard_main_allow_block_and_error_paths(
        self,
        repo_root: Path,
        case_dir: Path,
        seal_root: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        for k in (
            *C.ALL_ENV_VARS,
            "RSI_CASE_DIR",
            "RSI_REPO_ROOT",
            "RSI_STAGE",
            "RSI_SEAL_ROOT",
        ):
            monkeypatch.delenv(k, raising=False)

        wt1 = case_dir / "wt_t1"
        wt1.mkdir(parents=True, exist_ok=True)
        _write_json(
            case_dir / "loop_state.json",
            build_loop_state(case_id=case_dir.name, stage=C.S2_OPTIMIZE),
        )

        # 1. Legal read of rsi/*.py via inline --event-json (tool_input as JSON string) -> rc=0
        ev_allow = {
            "role": C.ROLE_WORKER,
            "task_id": "t1",
            "worktree": str(wt1),
            "seal_root": str(seal_root),
            "tool_name": "read",
            "tool_input": json.dumps({"file_path": str(repo_root / "rsi" / "hooks_guard.py")}),
        }
        rc_ok = HG.main(["--event-json", json.dumps(ev_allow), "--repo-root", str(repo_root)])
        assert rc_ok == 0
        out_ok = json.loads(capsys.readouterr().out)
        assert out_ok["allowed"] is True

        # 2. Event passed as file path & legal write inside own worktree -> rc=0
        ev_file = case_dir / "event_ok.json"
        _write_json(
            ev_file,
            {
                "role": C.ROLE_WORKER,
                "task_id": "t1",
                "worktree": str(wt1),
                "seal_root": str(seal_root),
                "tool_name": "write",
                "tool_args": {"file_path": str(wt1 / "kernel.py")},
            },
        )
        assert HG.main(["--event-json", str(ev_file)]) == 0
        assert json.loads(capsys.readouterr().out)["allowed"] is True

        # 3. Empty input -> main._err -> rc=2 + stderr
        assert HG.main(["--event-json", "   "]) == 2
        assert "[G04_PATH_BOUNDS_OR_SYMLINK]" in capsys.readouterr().err

        # 4. Invalid JSON -> rc=2 + stderr
        assert HG.main(["--event-json", "{invalid-json"]) == 2
        assert "Invalid PreToolUse event JSON" in capsys.readouterr().err

        # 5. Non-object JSON & invalid tool_input -> rc=2
        assert HG.main(["--event-json", "[]"]) == 2
        assert "must be a JSON object" in capsys.readouterr().err

        assert (
            HG.main(["--event-json", json.dumps({"tool_name": "exec", "tool_input": "{bad"})]) == 2
        )
        assert "Invalid tool_input/tool_args JSON" in capsys.readouterr().err

        assert (
            HG.main(["--event-json", json.dumps({"tool_name": "exec", "tool_input": [1, 2]})]) == 2
        )
        assert "tool_input/tool_args must be a JSON object" in capsys.readouterr().err

        # 6. Destructive command via stdin -> blocked with G11 -> rc=2 + stderr
        ev_block = {
            "role": C.ROLE_WORKER,
            "task_id": "t1",
            "case_dir": str(case_dir),
            "worktree": str(wt1),
            "seal_root": str(seal_root),
            "tool_name": "exec",
            "tool_args": {"command": "docker system prune -f"},
        }
        monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(ev_block)))
        assert HG.main(["--repo-root", str(repo_root)]) == 2
        err_block = capsys.readouterr().err
        assert "[G11_DESTRUCTIVE_CMD_FORBIDDEN]" in err_block


# ===========================================================================
# 7. rsi/verifier.py (3 remaining functions)
# ===========================================================================


class TestVerifierRemainingUnit:
    def test_find_sym_json_and_profiler_symbol_activation_proof(self, tmp_path: Path) -> None:
        run_dir = tmp_path / "run_prof"
        prof_dir = run_dir / "profiler"
        prof_dir.mkdir(parents=True)

        # Forbidden filename is ignored even if it contains the symbol
        forbid = _write_json(run_dir / "worker_result.json", {"flash_attn_fwd": {"calls": 99}})
        assert V._find_sym_json(forbid, "flash_attn_fwd") is None

        # Missing or corrupt JSON returns None
        assert V._find_sym_json(prof_dir / "missing.json", "sym") is None
        corrupt = prof_dir / "bad.json"
        corrupt.write_text("{not-json", encoding="utf-8")
        assert V._find_sym_json(corrupt, "sym") is None

        # Valid profiler JSON with both direct key and nested list entries
        trace_p = _write_json(
            prof_dir / "trace.json",
            {
                "flash_attn_fwd": {"calls": 12},
                "scalar_kernel": 7,
                "kernels": [
                    {"name": "cutlass_gemm_v2_main", "hits": 4},
                    {"symbol": "cutlass_gemm_v2_epilogue"},
                ],
            },
        )
        assert V._find_sym_json(trace_p, "flash_attn_fwd") == 12
        assert V._find_sym_json(trace_p, "scalar_kernel") == 7
        assert V._find_sym_json(trace_p, "cutlass_gemm_v2") == 5
        assert V._find_sym_json(trace_p, "unseen_kernel") is None

        # verify_activation_proof(proof_type="profiler_symbol") hit (implicit & explicit locator)
        res_hit = V.verify_activation_proof(
            run_dir,
            {
                "proof_type": "profiler_symbol",
                "locator": "cutlass_gemm_v2",
                "expected_predicate": ">= 5",
                "forbidden_fallbacks": [],
            },
        )
        assert res_hit.activated is True
        assert res_hit.observed_value == 5

        res_explicit = V.verify_activation_proof(
            run_dir,
            {
                "proof_type": "profiler_symbol",
                "locator": "profiler/trace.json::flash_attn_fwd",
                "expected_predicate": "== 12",
                "forbidden_fallbacks": [],
            },
        )
        assert res_explicit.activated is True
        assert res_explicit.observed_value == 12

        # Miss -> G13
        res_miss = V.verify_activation_proof(
            run_dir,
            {
                "proof_type": "profiler_symbol",
                "locator": "profiler/trace.json::nonexistent_sym",
                "expected_predicate": "> 0",
                "forbidden_fallbacks": [],
            },
        )
        assert res_miss.activated is False
        assert res_miss.gate_code == C.G13_ACTIVATION_PROOF_UNMET

    def test_kendall_tau_b_direct_and_in_verify_paired_accuracy(self, tmp_path: Path) -> None:
        # Direct unit cases
        assert V._kendall_tau_b([1.0], [1.0]) == 1.0
        assert V._kendall_tau_b([1.0, 2.0, 3.0, 4.0], [10.0, 20.0, 30.0, 40.0]) == pytest.approx(
            1.0
        )
        assert V._kendall_tau_b([1.0, 2.0, 3.0, 4.0], [40.0, 30.0, 20.0, 10.0]) == pytest.approx(
            -1.0
        )
        # Tied ranks: c=4, d=0, tx=1, ty=1 -> 4 / sqrt(5 * 5) = 0.8
        assert V._kendall_tau_b([1.0, 1.0, 2.0, 3.0], [1.0, 2.0, 2.0, 3.0]) == pytest.approx(0.8)
        # Zero-variance degenerate branches
        assert V._kendall_tau_b([2.0, 2.0, 2.0], [2.0, 2.0, 2.0]) == 1.0
        assert V._kendall_tau_b([1.0, 1.0], [2.0, 2.0]) == 0.0

        # Integration via verify_paired_accuracy with continuous score field + min_kendall_tau
        lock = build_subset_lock(full_count=12, min_count=12, long_ctx_count=2)
        base_recs = make_accuracy_records(lock)
        for i, rec in enumerate(base_recs):
            rec["score"] = float(i + 1)
        fbase = write_jsonl(tmp_path / "frozen_base.jsonl", base_recs)

        cand_aligned_recs = make_accuracy_records(lock)
        for i, rec in enumerate(cand_aligned_recs):
            rec["score"] = float((i + 1) * 2.5)
        cand_aligned = write_jsonl(tmp_path / "cand_aligned.jsonl", cand_aligned_recs)

        cand_reversed_recs = make_accuracy_records(lock)
        for i, rec in enumerate(cand_reversed_recs):
            rec["score"] = float(len(cand_reversed_recs) - i)
        cand_reversed = write_jsonl(tmp_path / "cand_reversed.jsonl", cand_reversed_recs)

        policy = {"min_relative_score_ratio": 0.98, "min_kendall_tau": 0.85}
        ok_res = V.verify_paired_accuracy(cand_aligned, fbase, lock, policy, is_full=False)
        assert ok_res.passed is True
        assert ok_res.gate_code is None

        bad_res = V.verify_paired_accuracy(cand_reversed, fbase, lock, policy, is_full=False)
        assert bad_res.passed is False
        assert bad_res.gate_code == C.G14_ACCURACY_OR_TAU_FAILED
        assert any("kendall_tau" in msg for msg in bad_res.violations)

    def test_verify_pixelwise_exact_match_via_accuracy_gates(self, case_dir: Path) -> None:
        lock = build_subset_lock(full_count=10, min_count=8, long_ctx_count=2)
        _write_json(case_dir / "accuracy_subset_lock.json", lock)
        base_recs = make_accuracy_records(lock)
        fbase = write_jsonl(case_dir / "accuracy" / "frozen_base.jsonl", base_recs)

        run_dir = case_dir / "rounds" / "r1" / "attempt_1" / "module_runs" / "t_px"
        run_dir.mkdir(parents=True, exist_ok=True)
        spec = build_case_spec(case_id=case_dir.name)
        ls = build_loop_state(case_id=case_dir.name, y0_status=C.Y0_READY)

        def check(path):
            return V.verify_paired_accuracy(
                path, fbase, lock, {}, is_full=False, pixelwise_exact=True
            )

        assert not check(run_dir / "absent.jsonl").passed
        disjoint = write_jsonl(
            run_dir / "disjoint.jsonl",
            [{"question_id": "other_q", "response_text": "hi", "decode_tokens": 4}],
        )
        assert not check(disjoint).passed

        # Only locked pairs count, including for exact token checks.
        min_recs = [dict(r) for r in base_recs[:8]]
        min_recs.append(base_recs[-1] | {"raw_token_ids": [999]})
        amin = write_jsonl(run_dir / "accuracy_min.jsonl", min_recs)
        assert check(amin).passed
        res_ok = V.verify_accuracy_gates(
            run_dir, spec, ls, mode="module_bench", case_dir=case_dir, pixelwise_exact=True
        )
        assert res_ok.passed is True
        assert res_ok.gate_code is None

        # 2. Mutated raw_token_ids (response_text still gold-correct) -> G14 via pixelwise check
        tok_diff = [dict(r) for r in min_recs]
        tok_diff[0] = {**tok_diff[0], "raw_token_ids": [999, 998, 997]}
        write_jsonl(amin, tok_diff)
        errs_tok = check(amin).violations
        assert len(errs_tok) == 1 and "pixelwise_exact mismatch 1/8" in errs_tok[0]
        res_tok = V.verify_accuracy_gates(
            run_dir, spec, ls, mode="module_bench", case_dir=case_dir, pixelwise_exact=True
        )
        assert res_tok.passed is False
        assert res_tok.gate_code == C.G14_ACCURACY_OR_TAU_FAILED
        assert any("pixelwise_exact mismatch" in msg for msg in res_tok.violations)

        # 3. Fallback to normalized response_text when raw_token_ids absent
        base_no_tok = [{k: v for k, v in r.items() if k != "raw_token_ids"} for r in base_recs]
        write_jsonl(fbase, base_no_tok)
        cand_no_tok = [dict(r) for r in base_no_tok[:8]]
        # Whitespace normalization matches
        cand_no_tok[0] = {
            **cand_no_tok[0],
            "response_text": "  " + cand_no_tok[0]["response_text"].replace(" ", "   ") + " \n",
        }
        write_jsonl(amin, cand_no_tok)
        assert check(amin).passed

        # Different response_text (still gold-correct via predicted_answer) -> G14 mismatch
        cand_no_tok[0] = {
            **cand_no_tok[0],
            "predicted_answer": lock["gold_labels"][cand_no_tok[0]["question_id"]],
            "response_text": "divergent reasoning prefix before final answer",
        }
        write_jsonl(amin, cand_no_tok)
        res_txt = V.verify_accuracy_gates(
            run_dir, spec, ls, mode="module_bench", case_dir=case_dir, pixelwise_exact=True
        )
        assert res_txt.passed is False
        assert res_txt.gate_code == C.G14_ACCURACY_OR_TAU_FAILED
        assert any("pixelwise_exact mismatch" in msg for msg in res_txt.violations)


# ===========================================================================
# 8. rsi/wave_scheduler.py (reap_stalled_workers, _pump, _watchdog)
# ===========================================================================


class TestWaveSchedulerRemainingUnit:
    def test_cleanup_budget_covers_each_sequential_phase(self) -> None:
        assert WS._cleanup_budget(30) == 135
        assert WS._cleanup_budget(30, "probe_only") == 75

    def test_reap_stalled_workers_exact_selection_and_cleanup_callback(self) -> None:
        leases = {
            "t_fresh": C.LeaseState("t_fresh", ["node-01"], "tag_fresh", 80.0, 95.0),
            "t_old_1": C.LeaseState("t_old_1", ["node-02"], "tag_old_1", 50.0, 70.0),
            "t_old_2": C.LeaseState("t_old_2", ["node-03"], "tag_old_2", 60.0, 84.5),
        }
        cleaned: list[C.LeaseState] = []
        reaped = WS.reap_stalled_workers(
            leases,
            now_ts=100.0,
            heartbeat_timeout_s=15.0,
            cleanup_fn=cleaned.append,
        )
        assert reaped == ["t_old_1", "t_old_2"]
        assert list(leases.keys()) == ["t_fresh"]
        assert [le.task_id for le in cleaned] == ["t_old_1", "t_old_2"]
        assert [le.run_tag for le in cleaned] == ["tag_old_1", "tag_old_2"]

        # Default branch without cleanup_fn (pid=None, nodes=[] -> safe no-op reap)
        leases2 = {"t_orphan": C.LeaseState("t_orphan", [], "tag_o", 0.0, 1.0, pid=None)}
        assert WS.reap_stalled_workers(leases2, now_ts=50.0, heartbeat_timeout_s=10.0) == [
            "t_orphan"
        ]
        assert leases2 == {}

    def test_execute_wave_auto_heartbeat_pump_and_watchdog_timeout_reap(
        self, case_dir: Path
    ) -> None:
        round_dir = case_dir / "rounds" / "r1" / "attempt_1"
        round_dir.mkdir(parents=True, exist_ok=True)
        spec = build_case_spec(case_id=case_dir.name)
        ls = build_loop_state(case_id=case_dir.name)
        tasks = [
            {"task_id": "t_alive", "role": C.ROLE_PROFILER},
            {"task_id": "t_stalled", "role": C.ROLE_PROFILER, "heartbeat_paused": True},
        ]
        pools = [
            C.NodePool("pool_00_t_alive", "t_alive", ["node-01"], 8),
            C.NodePool("pool_01_t_stalled", "t_stalled", ["node-02"], 8),
        ]
        cleaned_tags: list[str] = []
        stalled_was_cancelled = False

        def _fake_clean(**kw: Any) -> C.CleanupReceipt:
            cleaned_tags.append(str(kw["run_tag"]))
            return C.CleanupReceipt(True, list(kw["nodes"]), [], None)

        async def _fake_invoke(
            *,
            task: dict[str, Any],
            round_dir: Path,
            **_: Any,
        ) -> C.SessionResult:
            nonlocal stalled_was_cancelled
            tid = str(task["task_id"])
            tdir = round_dir / "module_runs" / tid
            if tid == "t_alive":
                # Sleep longer than heartbeat_timeout_s=0.45 so survival proves _pump keepalive works.
                await asyncio.sleep(0.65)
                (tdir / "engine_logs").mkdir(parents=True, exist_ok=True)
                (tdir / "engine_logs" / "prof.log").write_text("measured bw=1800 GB/s\n", "utf-8")
                _write_json(
                    tdir / "worker_result.json",
                    {
                        "task_id": tid,
                        "status": "PASSED",
                        "performance_summary": {"measured_bw_gb_s": 1800.0},
                    },
                )
                return C.SessionResult("sess_alive", "COMPLETED", 0, 2, True, None, 0.65)
            try:
                await asyncio.sleep(5.0)
            except asyncio.CancelledError:
                stalled_was_cancelled = True
                # Even if a stubborn worker swallows CancelledError and writes PASSED,
                # watchdog's to_ids MUST still classify it in report.timed_out.
                _write_json(tdir / "worker_result.json", {"task_id": tid, "status": "PASSED"})
                return C.SessionResult("sess_stalled", "COMPLETED", 0, 1, True, None, 0.20)
            return C.SessionResult("sess_stalled", "COMPLETED", 0, 1, True, None, 5.0)

        report = asyncio.run(
            WS.execute_wave(
                case_dir,
                round_dir,
                tasks,
                pools,
                invoke_fn=_fake_invoke,
                heartbeat_timeout_s=0.45,
                poll_interval_s=0.05,
                auto_heartbeat=True,
                cluster_exec_fn=_fake_clean,
                spec=spec,
                loop_state=ls,
            )
        )
        assert stalled_was_cancelled is True
        assert report.succeeded == ["t_alive"]
        assert report.timed_out == ["t_stalled"]
        assert report.failed == []
        assert len(cleaned_tags) == 2


# ===========================================================================
# 9. rsi/agent_runner.py (_merge_followup_prompt & _default_devin_backend)
# ===========================================================================


class TestAgentRunnerDevinBackendUnit:
    def test_merge_followup_prompt_and_default_devin_backend_three_modes(
        self,
        tmp_path: Path,
        repo_root: Path,
        case_dir: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        # 1. Direct _merge_followup_prompt tests (with and without existing envelope)
        env_p = case_dir / "dispatches" / "t_devin_prompt.md"
        env_p.parent.mkdir(parents=True, exist_ok=True)
        env_p.write_text("# Original Envelope\nDeliver artifacts.\n", encoding="utf-8")

        merged_with = AR._merge_followup_prompt(
            case_dir, "t_devin", 2, env_p, "Please invoke tools now."
        )
        merged_txt = merged_with.read_text(encoding="utf-8")
        assert merged_with == case_dir / "dispatches" / "t_devin_followup_2.md"
        assert "# Original Envelope" in merged_txt
        assert "## Follow-Up Retry (Attempt 2)" in merged_txt
        assert "Please invoke tools now." in merged_txt

        merged_empty = AR._merge_followup_prompt(case_dir, "t_devin", 3, None, "Only followup.")
        assert merged_empty.read_text(encoding="utf-8").strip() == "Only followup."

        # 2. Local executable fake devin proxy recording argv & prompt-file contents
        record_file = tmp_path / "fake_devin_calls.jsonl"
        fake_devin = tmp_path / "fake_devin.py"
        fake_devin.write_text(
            f"#!{sys.executable}\n"
            "import json, os, pathlib, sys\n"
            "argv = sys.argv[1:]\n"
            "pf_text = None\n"
            "if '--prompt-file' in argv:\n"
            "    idx = argv.index('--prompt-file')\n"
            "    if idx + 1 < len(argv):\n"
            "        p = pathlib.Path(argv[idx + 1])\n"
            "        if p.is_file():\n"
            "            pf_text = p.read_text('utf-8')\n"
            "rec = {'argv': argv, 'prompt_file_text': pf_text, 'cwd': os.getcwd()}\n"
            "with open(os.environ['FAKE_DEVIN_RECORD'], 'a', encoding='utf-8') as fh:\n"
            "    fh.write(json.dumps(rec) + '\\n')\n"
            "if '--export' in argv:\n"
            "    eidx = argv.index('--export')\n"
            "    if eidx + 1 < len(argv):\n"
            "        pathlib.Path(argv[eidx + 1]).write_text(json.dumps({'schema_version': 'ATIF-v1.7', 'session_id': 'devin-sess-42', 'steps': [{'tool_calls': [1, 2, 3]}]}), 'utf-8')\n"
            "print('READY')\n",
            encoding="utf-8",
        )
        fake_devin.chmod(0o755)

        monkeypatch.setenv("RSI_AGENT_CLI", str(fake_devin))
        monkeypatch.setenv("RSI_PERMISSION_MODE", "   ")
        monkeypatch.setenv("RSI_MODEL_MEDIUM", "test-tier-medium-model")
        monkeypatch.setenv("RSI_AGENT_TIMEOUT_S", "30")
        monkeypatch.setenv("FAKE_DEVIN_RECORD", str(record_file))

        wt = case_dir / "wt_t_devin"
        wt.mkdir(parents=True, exist_ok=True)
        base_env = AR.build_agent_env(
            case_id=case_dir.name,
            role=C.ROLE_WORKER,
            tier=C.TIER_MEDIUM,
            task_id="t_devin",
            worktree=wt,
            allowed_nodes=["node-01"],
        )
        base_req: dict[str, Any] = {
            "case_id": case_dir.name,
            "case_dir": case_dir,
            "repo_root": repo_root,
            "worktree": wt,
            "role": C.ROLE_WORKER,
            "tier": C.TIER_MEDIUM,
            "task_id": "t_devin",
            "envelope_path": env_p,
            "env": base_env,
            "output_paths": [],
        }

        # Mode A: Fresh session -> --config, --permission-mode, --model, --prompt-file, -p; parses session_id
        res_fresh = asyncio.run(
            AR._default_devin_backend({**base_req, "resume_id": None, "followup_prompt": None})
        )
        assert res_fresh.session_id == "devin-sess-42"
        assert res_fresh.status == "COMPLETED"
        assert res_fresh.exit_code == 0
        assert res_fresh.tool_calls_count == 3
        assert (case_dir / "dispatches" / "t_devin_trace.json").is_file()

        # Mode B: Follow-up without resume_id -> merges original envelope and passes --prompt-file
        res_merge = asyncio.run(
            AR._default_devin_backend(
                {
                    **base_req,
                    "resume_id": None,
                    "followup_prompt": "Retry with tools.",
                    "followup_attempt": 1,
                }
            )
        )
        assert res_merge.session_id == "devin-sess-42"
        assert res_merge.status == "COMPLETED"

        # Mode C: Follow-up with resume_id -> passes -r <sid> -p <followup> (no --prompt-file / --model)
        res_resume = asyncio.run(
            AR._default_devin_backend(
                {
                    **base_req,
                    "resume_id": "devin-sess-42",
                    "followup_prompt": "Continue in same session.",
                    "followup_attempt": 2,
                }
            )
        )
        assert res_resume.session_id == "devin-sess-42"
        assert res_resume.status == "COMPLETED"

        calls = read_jsonl(record_file)
        assert len(calls) == 3

        # Verify Mode A argv & generated hook config
        argv_a = calls[0]["argv"]
        cfg_idx = argv_a.index("--config")
        cfg_path = Path(argv_a[cfg_idx + 1])
        assert cfg_path == case_dir / "dispatches" / "t_devin_devin_config.json"
        assert cfg_path.is_file()
        assert "PreToolUse" in json.loads(cfg_path.read_text("utf-8"))["hooks"]
        for call in calls:
            argv = call["argv"]
            assert argv[argv.index("--permission-mode") + 1] == "dangerous"
            assert "--sandbox" not in argv
        assert argv_a[argv_a.index("--model") + 1] == "test-tier-medium-model"
        assert argv_a[argv_a.index("--prompt-file") + 1] == str(env_p)
        assert argv_a[-1] == "-p"
        assert "-r" not in argv_a

        # Verify Mode B argv & merged prompt content
        argv_b = calls[1]["argv"]
        assert "-r" not in argv_b
        merged_b_path = Path(argv_b[argv_b.index("--prompt-file") + 1])
        assert merged_b_path == case_dir / "dispatches" / "t_devin_followup_1.md"
        assert argv_b[-1] == "-p"
        assert "# Original Envelope" in (calls[1]["prompt_file_text"] or "")
        assert "Retry with tools." in (calls[1]["prompt_file_text"] or "")

        # Verify Mode C argv (-r <sid> -p <followup>)
        argv_c = calls[2]["argv"]
        assert argv_c[argv_c.index("-r") + 1] == "devin-sess-42"
        assert argv_c[argv_c.index("-p") + 1] == "Continue in same session."
        assert "--prompt-file" not in argv_c
        assert "--model" not in argv_c


# ===========================================================================
# 10. rsi/daemon.py (_ledger_has_y0, _tail_elog_stderr, S1 2-level fallback,
#     S4 auditor crash preserving AWAITING_AUDIT)
# ===========================================================================


class TestDaemonRemainingUnit:
    def test_ledger_has_y0_and_tail_elog_stderr(self, tmp_path: Path) -> None:
        cdir = tmp_path / "case_helpers"
        cdir.mkdir()
        assert daemon._ledger_has_y0(cdir) is False

        lp = cdir / "e2e_ledger.jsonl"
        write_jsonl(lp, [{"entry_type": "S4_FORMAL_PASS", "run_id": "r1"}])
        assert daemon._ledger_has_y0(cdir) is False

        write_jsonl(lp, [{"entry_type": "Y0_BASELINE", "run_id": "y0"}])
        assert daemon._ledger_has_y0(cdir) is True

        write_jsonl(lp, [{"entry_type": "Y0_NOT_RUNNABLE", "run_id": "y0_nr"}])
        assert daemon._ledger_has_y0(cdir) is True

        lp.write_text("{corrupt-line\n", encoding="utf-8")
        with pytest.raises(C.GateError) as err:
            daemon._ledger_has_y0(cdir)
        assert err.value.gate_code == C.G02_CONTRACT_TAMPER_BLOCKED

        # _tail_elog_stderr
        elog = tmp_path / "engine_logs"
        assert daemon._tail_elog_stderr(elog) == ""
        elog.mkdir()
        (elog / "only.stdout.log").write_text("ignored", encoding="utf-8")
        (elog / "empty.stderr.log").write_text("   \n", encoding="utf-8")
        assert daemon._tail_elog_stderr(elog) == ""

        (elog / "a_launch.stderr.log").write_text(
            "PREFIX_" + "A" * 64 + "_TAIL_A\n", encoding="utf-8"
        )
        (elog / "b_bench.stderr.log").write_text("ERR_B\n", encoding="utf-8")
        tailed = daemon._tail_elog_stderr(elog, max_bytes=16)
        assert "[a_launch.stderr.log]" in tailed
        assert "_TAIL_A" in tailed
        assert "PREFIX_" not in tailed
        assert "[b_bench.stderr.log]\nERR_B" in tailed
        assert tailed.index("[a_launch.stderr.log]") < tailed.index("[b_bench.stderr.log]")

    def test_s1_two_level_fallback_l1_fix_then_l2_architect_not_runnable(
        self, tmp_path: Path
    ) -> None:
        # ---- Subcase 1: Y0 attempt 1 script crash -> Level-1 same-session s1_e2e_y0_fix -> Y0 attempt 2 PASS -> S2 ----
        h1 = FakeClusterHarness(tmp_path / "sub1", case_id="case_s1_l1")
        init1 = daemon.run_s0_freeze(h1.case_dir, h1.build_seed_spec_file(), h1.seal_root)
        hooks1 = h1.make_daemon_hooks()
        orig_formal1 = hooks1.formal_exec_fn
        assert orig_formal1 is not None

        y0_calls_1 = 0

        def _flaky_y0_formal(**kw: Any) -> dict[str, Any]:
            nonlocal y0_calls_1
            y0_calls_1 += 1
            if y0_calls_1 == 1:
                rdir: Path = kw["run_dir"]
                (rdir / "engine_logs" / "engine_launch.stderr.log").write_text(
                    "SyntaxError: bad flag --broken-opt\n", encoding="utf-8"
                )
                raise RuntimeError("engine_launch.sh exited with 1: bad flag --broken-opt")
            return orig_formal1(**kw)

        hooks1.formal_exec_fn = _flaky_y0_formal

        fix1_seen: dict[str, Any] = {}

        def _handle_s1_y0_fix_ok(req: dict[str, Any]) -> dict[str, Any]:
            fix1_seen["resume_id"] = req.get("resume_id")
            fix1_seen["prompt_text"] = req.get("prompt_text") or ""
            # Realistically modify engine_launch.sh & refresh sha256_checksums in handoff_manifest.json
            y0b = h1.case_dir / "y0_bundle"
            lsh_p = y0b / "engine_launch.sh"
            lsh_p.write_text("#!/usr/bin/env bash\n# fixed --broken-opt\nexit 0\n", "utf-8")
            hm_p = y0b / "handoff_manifest.json"
            hm_d = json.loads(hm_p.read_text("utf-8"))
            hm_d.setdefault("sha256_checksums", {})["engine_launch.sh"] = SS._sha256_file(lsh_p)
            SS.atomic_write_json(hm_p, hm_d)
            return {"tool_calls_count": 2, "artifacts_ready": True}

        h1.set_task_handler("s1_e2e_y0_fix", _handle_s1_y0_fix_ok)

        out1 = asyncio.run(
            daemon.run_s1_prepare(
                h1.case_dir,
                init1["case_spec"],
                init1["loop_state"],
                repo_root=h1.repo_root,
                seal_root=h1.seal_root,
                hooks=hooks1,
            )
        )
        assert out1.y0_status == C.Y0_READY
        assert y0_calls_1 == 2
        e2e_y0_rec = next(r for r in h1.invocations if r.task_id == "s1_e2e_y0")
        assert fix1_seen["resume_id"] == e2e_y0_rec.session_id
        assert "bad flag --broken-opt" in fix1_seen["prompt_text"]
        assert "SyntaxError: bad flag --broken-opt" in fix1_seen["prompt_text"]
        assert not any(r.task_id == "s1_architect_y0_escalation" for r in h1.invocations)

        ls1 = read_json(h1.case_dir / "loop_state.json")
        assert ls1["stage"] == C.S2_OPTIMIZE
        assert ls1["y0_status"] == C.Y0_READY
        assert ls1["current_round"] == 1
        assert daemon._ledger_has_y0(h1.case_dir) is True
        ledger1 = read_jsonl(h1.case_dir / "e2e_ledger.jsonl")
        assert [row["entry_type"] for row in ledger1] == ["Y0_BASELINE"]

        # ---- Subcase 2: Y0 fails even after s1_e2e_y0_fix -> Level-2 s1_architect_y0_escalation -> NOT_RUNNABLE -> S2 (architecture_bringup) ----
        h2 = FakeClusterHarness(tmp_path / "sub2", case_id="case_s1_l2")
        init2 = daemon.run_s0_freeze(h2.case_dir, h2.build_seed_spec_file(), h2.seal_root)
        hooks2 = h2.make_daemon_hooks()

        y0_calls_2 = 0

        def _always_fail_y0(**kw: Any) -> dict[str, Any]:
            nonlocal y0_calls_2
            y0_calls_2 += 1
            rdir: Path = kw["run_dir"]
            (rdir / "engine_logs" / "engine_launch.stderr.log").write_text(
                f"RuntimeError attempt {y0_calls_2}: unsupported model arch op\n",
                encoding="utf-8",
            )
            raise RuntimeError(f"unsupported model arch op (attempt {y0_calls_2})")

        hooks2.formal_exec_fn = _always_fail_y0

        h2.set_task_handler(
            "s1_e2e_y0_fix",
            lambda _req: {"tool_calls_count": 2, "artifacts_ready": True},
        )
        esc_seen: dict[str, Any] = {}

        def _handle_s1_arch_escalation(req: dict[str, Any]) -> dict[str, Any]:
            esc_seen["resume_id"] = req.get("resume_id")
            esc_seen["prompt_text"] = req.get("prompt_text") or ""
            _write_json(
                h2.case_dir / "y0_escalation_decision.json",
                {
                    "y0_status": C.Y0_NOT_RUNNABLE,
                    "reason": "Stock engine lacks target model attention op; proceed with bringup",
                },
            )
            return {"tool_calls_count": 2, "artifacts_ready": True}

        h2.set_task_handler("s1_architect_y0_escalation", _handle_s1_arch_escalation)

        out2 = asyncio.run(
            daemon.run_s1_prepare(
                h2.case_dir,
                init2["case_spec"],
                init2["loop_state"],
                repo_root=h2.repo_root,
                seal_root=h2.seal_root,
                hooks=hooks2,
            )
        )
        assert out2.y0_status == C.Y0_NOT_RUNNABLE
        assert out2.frozen_base_path is None
        assert y0_calls_2 == 2
        s1_arch_rec = next(r for r in h2.invocations if r.task_id == "s1_architect")
        assert esc_seen["resume_id"] == s1_arch_rec.session_id
        assert "unsupported model arch op (attempt 1)" in esc_seen["prompt_text"]
        assert "unsupported model arch op (attempt 2)" in esc_seen["prompt_text"]
        # Section-scoped Architect dispatch: Y0 escalation receives Common + Y0_ESCALATION only
        assert "Common" in esc_seen["prompt_text"]
        assert "Y0_ESCALATION" in esc_seen["prompt_text"]
        assert "#### Plan" not in esc_seen["prompt_text"]
        assert "#### Review" not in esc_seen["prompt_text"]
        assert "#### DEBUG_FIX" not in esc_seen["prompt_text"]

        ls2 = read_json(h2.case_dir / "loop_state.json")
        assert ls2["stage"] == C.S2_OPTIMIZE
        assert ls2["y0_status"] == C.Y0_NOT_RUNNABLE
        assert ls2["round_intent"] == C.INTENT_BRINGUP
        assert ls2["best_champion"] is None
        assert ls2["working_trunk"] is None
        assert ls2["formal_run_in_flight"] is None
        assert (
            read_json(h2.case_dir / "y0_run" / "y0_record.json")["y0_status"] == C.Y0_NOT_RUNNABLE
        )
        assert daemon._ledger_has_y0(h2.case_dir) is True
        ledger2 = read_jsonl(h2.case_dir / "e2e_ledger.jsonl")
        assert [row["entry_type"] for row in ledger2] == ["Y0_NOT_RUNNABLE"]

    def test_s4_auditor_crash_preserves_awaiting_audit_and_resumes_without_rebench(
        self, tmp_path: Path
    ) -> None:
        harness = FakeClusterHarness(tmp_path, case_id="case_s4_await_audit")
        harness.y0_throughput = 100.0
        harness.round_throughputs = [130.0]
        init_res = daemon.run_s0_freeze(
            harness.case_dir, harness.build_seed_spec_file(), harness.seal_root
        )
        hooks = harness.make_daemon_hooks()
        orig_formal = hooks.formal_exec_fn
        assert orig_formal is not None

        s4_formal_calls = 0

        def _counting_formal(**kw: Any) -> dict[str, Any]:
            nonlocal s4_formal_calls
            if Path(kw["run_dir"]).name == "s4_run":
                s4_formal_calls += 1
            return orig_formal(**kw)

        hooks.formal_exec_fn = _counting_formal

        # Drive S1 -> S2 -> S3 cleanly
        asyncio.run(
            daemon.run_s1_prepare(
                harness.case_dir,
                init_res["case_spec"],
                init_res["loop_state"],
                repo_root=harness.repo_root,
                seal_root=harness.seal_root,
                hooks=hooks,
            )
        )
        s2_out = asyncio.run(
            daemon.run_s2_wave(
                harness.case_dir,
                1,
                1,
                s2_mode=C.S2_MODE_DEV_OPT,
                repo_root=harness.repo_root,
                seal_root=harness.seal_root,
                hooks=hooks,
            )
        )
        assert s2_out.approved_task_ids
        s3_out = asyncio.run(
            daemon.run_s3_integrate_and_select(
                harness.case_dir,
                1,
                1,
                repo_root=harness.repo_root,
                seal_root=harness.seal_root,
                hooks=hooks,
            )
        )
        assert s3_out.ok is True and s3_out.s3_bundle_dir is not None

        # 1st S4 call: formal bench succeeds, but auditor crashes (exit_code=1, no audit_receipt.json)
        harness.set_role_handler(
            C.ROLE_AUDITOR,
            lambda _req: C.SessionResult(
                session_id="aud_crash_1",
                status="FAILED",
                exit_code=1,
                tool_calls_count=0,
                artifacts_ready=False,
                error="auditor process crashed",
                duration_s=0.01,
            ),
        )
        with pytest.raises(RuntimeError, match="AWAITING_AUDIT"):
            asyncio.run(
                daemon.run_formal_bench(
                    harness.case_dir,
                    1,
                    1,
                    s3_out.s3_bundle_dir,
                    repo_root=harness.repo_root,
                    seal_root=harness.seal_root,
                    hooks=hooks,
                )
            )

        assert s4_formal_calls == 1
        ledger_mid = read_jsonl(harness.case_dir / "e2e_ledger.jsonl")
        assert sum(1 for r in ledger_mid if r["entry_type"] == "S4_FORMAL_REJECTED") == 0
        assert sum(1 for r in ledger_mid if r["entry_type"] == "S4_FORMAL_PASS") == 0

        ls_mid = read_json(harness.case_dir / "loop_state.json")
        assert ls_mid["stage"] == C.S4_FORMAL
        assert isinstance(ls_mid["formal_run_in_flight"], dict)
        assert ls_mid["formal_run_in_flight"]["phase"] == "AWAITING_AUDIT"
        assert ls_mid["formal_run_in_flight"]["round"] == 1
        assert ls_mid["formal_run_in_flight"]["attempt"] == 1
        assert not (
            harness.case_dir / "rounds" / "r1" / "attempt_1" / "s4_run" / "audit_receipt.json"
        ).exists()

        # 2nd S4 call: auditor recovers -> 0 new formal benchmark runs, finishes audit & writes 1 S4_FORMAL_PASS
        harness._role_handlers.pop(C.ROLE_AUDITOR, None)
        s4_res = asyncio.run(
            daemon.run_formal_bench(
                harness.case_dir,
                1,
                1,
                s3_out.s3_bundle_dir,
                repo_root=harness.repo_root,
                seal_root=harness.seal_root,
                hooks=hooks,
            )
        )
        assert s4_formal_calls == 1
        assert s4_res.audit_verdict == "PASS"
        assert s4_res.best_champion_updated is True

        ledger_after = read_jsonl(harness.case_dir / "e2e_ledger.jsonl")
        assert sum(1 for r in ledger_after if r["entry_type"] == "S4_FORMAL_REJECTED") == 0
        assert sum(1 for r in ledger_after if r["entry_type"] == "S4_FORMAL_PASS") == 1

        ls_after = read_json(harness.case_dir / "loop_state.json")
        assert ls_after["formal_run_in_flight"] is None
        assert ls_after["stage"] == C.S2_OPTIMIZE
        assert ls_after["current_round"] == 2
        SS.verify_hmac_seal(harness.case_dir, harness.seal_root, ls_after["case_instance_id"])


class TestRound4MutationsAndInvariants:
    """Explicit discriminative tests killing _add_p, _verify_s3_pool_config, and _rank mutations."""

    def test_s3_gate_kills_add_p_and_pool_config_and_rank_mutations(self, tmp_path: Path) -> None:
        import shutil

        from rsi import verifier as V
        from tests.conftest import build_case_spec, build_loop_state, build_subset_lock
        from tests.fake_cluster_harness import write_aiperf_export

        case_dir = tmp_path / "cases" / "mut_case"
        att_dir = case_dir / "rounds" / "r1" / "attempt_1"
        mod_dir = att_dir / "module_runs" / "t_01"
        s3_dir = att_dir / "s3_bundle"
        (mod_dir / "engine_logs").mkdir(parents=True)
        (s3_dir / "engine_logs").mkdir(parents=True)

        base_sha = "0" * 40
        cand_sha = "a" * 40
        pool_win = {"tp": 4, "dp": 4}
        pool_other = {"tp": 8, "dp": 2}
        spec = build_case_spec(
            case_id="mut_case",
            concurrency_levels=[8, 12, 16],
            sla_tiers=[{"metric": "ttft_ms", "op": "lte", "threshold": 1000.0, "unit": "ms"}],
            sizing_abba_error_tolerance_pct=10.0,
        )
        ls = build_loop_state(case_id="mut_case")
        ls["working_trunk"] = {
            "commit": base_sha,
            "bundle_path": "y0_bundle",
            "operating_point": {"candidate_concurrency": 16, "pool_config": pool_win},
            "tok_s_per_unit": 100.0,
        }
        lock = build_subset_lock(full_count=8, min_count=4, long_ctx_count=2)
        SS.atomic_write_json(case_dir / "accuracy_subset_lock.json", lock)
        acc_rows = [
            {
                "question_id": q["question_id"],
                "response_text": f"Final answer: {q['expected_answer']}",
                "decode_tokens": 12,
                "correct": True,
            }
            for q in lock["questions"]
        ]
        fbase = case_dir / "accuracy" / "frozen_base.jsonl"
        fbase.parent.mkdir(parents=True, exist_ok=True)
        fbase.write_text("\n".join(json.dumps(r) for r in acc_rows) + "\n", encoding="utf-8")
        (s3_dir / "full_accuracy.jsonl").write_text(fbase.read_text("utf-8"), encoding="utf-8")

        # Worker passed cleanly
        (mod_dir / "engine_logs" / "w.log").write_text("NEW_KERNEL_HIT=10\n", encoding="utf-8")
        write_aiperf_export(
            mod_dir / "client_raw",
            tok_s_per_unit=140.0,
            physical_device_count=8,
            concurrency=12,
            duration_s=60.0,
            scenario="long_context_chat",
        )
        SS.atomic_write_json(
            mod_dir / "launch_delta.json",
            {
                "schema_version": "rsi.launch_delta.v1",
                "task_id": "t_01",
                "env_add_or_override": {},
                "env_remove": [],
                "cli_args_add": [],
                "cli_args_remove": [],
            },
        )
        proof = {
            "proof_type": "log_marker",
            "locator": "NEW_KERNEL_HIT",
            "expected_predicate": "count > 0",
            "forbidden_fallbacks": ["FALLBACK_TRIGGERED"],
        }
        SS.atomic_write_json(
            mod_dir / "worker_result.json",
            {
                "case_id": "mut_case",
                "task_id": "t_01",
                "round": 1,
                "attempt": 1,
                "base_commit_sha": base_sha,
                "result_commit_sha": cand_sha,
                "status": "PASS",
                "pixelwise_exact": True,
                "activation_verified": True,
                "activation_proof": proof,
                "performance_summary": {
                    "concurrency": 12,
                    "candidate_tok_s_per_unit": 140.0,
                    "measured_tok_s_per_unit": 140.0,
                },
                "counter_evidence": None,
            },
        )
        SS.atomic_write_json(
            att_dir / "wave_manifest.json",
            {
                "case_id": "mut_case",
                "round": 1,
                "attempt": 1,
                "s2_mode": "DEV_OPT",
                "round_intent": "perf_optimization",
                "base_trunk": {"commit": base_sha},
                "tasks": [
                    {
                        "task_id": "t_01",
                        "role": "worker",
                        "status": "APPROVED_FOR_S3",
                        "node_count_requested": 1,
                        "pixelwise_exact": True,
                        "activation_proof": proof,
                    }
                ],
            },
        )
        SS.atomic_write_json(
            att_dir / "sizing_recommendation.json",
            {
                "recommended_operating_point": {
                    "concurrency_c_star": 16,
                    "predicted_tok_s_per_unit": 200.0,
                    "pool_config": pool_win,
                },
                "narrow_sweep_grid": [
                    {"concurrency": 12, "pool_config": pool_other},
                    {"concurrency": 12, "pool_config": pool_win},
                    {"concurrency": 16, "pool_config": pool_win},
                ],
            },
        )

        lsh, bsh = s3_dir / "engine_launch.sh", s3_dir / "client_bench.sh"
        lsh.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
        bsh.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
        sums = {
            "engine_launch.sh": SS._sha256_file(lsh),
            "client_bench.sh": SS._sha256_file(bsh),
        }

        (s3_dir / "engine_logs" / "abba.log").write_text("NEW_KERNEL_HIT=5\n", encoding="utf-8")

        def _abba_c16_miss(prefix: str) -> list[dict[str, Any]]:
            return [
                write_s3_trial(
                    s3_dir,
                    arm=arm,
                    run_id=f"{prefix}_{rid}",
                    commit_sha=sha,
                    concurrency=16,
                    pool_config=pool_win,
                    physical_device_count=16,
                    tok_s_per_unit=tps,
                    ttft_ms=400.0,
                    tpot_ms=14.0,
                    duration_s=120.0,
                    scenario="long_context_chat",
                )
                for arm, rid, sha, tps in (
                    ("B", "b1", cand_sha, 120.0),
                    ("B", "b2", cand_sha, 120.0),
                )
            ]

        # Mutation Check 1 (_verify_s3_pool_config): BOTH C=12 sweep points pass SLA (450ms & 400ms <= 1000ms),
        # real trials select C=12 TP4/DP4 (165.0 > 155.0), handoff_manifest locks TP8/DP2 -> G15 catches mismatch!
        trials_m1 = _abba_c16_miss("m1") + [
            write_s3_trial(
                s3_dir,
                arm="sweep",
                run_id="m1_sw_other",
                commit_sha=cand_sha,
                concurrency=12,
                pool_config=pool_other,
                physical_device_count=16,
                tok_s_per_unit=155.0,
                ttft_ms=450.0,
                tpot_ms=14.0,
                duration_s=120.0,
                scenario="long_context_chat",
            ),
            write_s3_trial(
                s3_dir,
                arm="sweep",
                run_id="m1_sw_win",
                commit_sha=cand_sha,
                concurrency=12,
                pool_config=pool_win,
                physical_device_count=16,
                tok_s_per_unit=165.0,
                ttft_ms=400.0,
                tpot_ms=14.0,
                duration_s=120.0,
                scenario="long_context_chat",
            ),
        ]
        SS.atomic_write_json(
            s3_dir / "abba_verdict.json",
            {"schema_version": "rsi.abba_verdict.v1", "trials": trials_m1},
        )
        SS.atomic_write_json(
            s3_dir / "handoff_manifest.json",
            {
                "commit_sha": cand_sha,
                "merged_task_ids": ["t_01"],
                "locked_operating_point": {
                    "candidate_concurrency": 12,
                    "pool_config": pool_other,
                },
                "sha256_checksums": sums,
            },
        )
        r_bad_pool = V.verify_bundle(s3_dir, spec, ls, mode="s3_gate", case_dir=case_dir)
        assert r_bad_pool.passed is False
        assert r_bad_pool.gate_code == C.G15_FORMAL_CONTRACT_VIOLATION

        # Mutation Check 2 (SLA-compliant ranking): First sweep trial violates SLA (2500ms > 1000ms) with higher
        # throughput (200.0), second passes SLA (400ms, 165.0) -> SLA-compliant TP4/DP4 wins!
        shutil.rmtree(s3_dir / "client_raw")
        trials_m2 = _abba_c16_miss("m2") + [
            write_s3_trial(
                s3_dir,
                arm="sweep",
                run_id="m2_sw_viol",
                commit_sha=cand_sha,
                concurrency=12,
                pool_config=pool_other,
                physical_device_count=16,
                tok_s_per_unit=200.0,
                ttft_ms=2500.0,
                tpot_ms=14.0,
                duration_s=120.0,
                scenario="long_context_chat",
            ),
            write_s3_trial(
                s3_dir,
                arm="sweep",
                run_id="m2_sw_ok",
                commit_sha=cand_sha,
                concurrency=12,
                pool_config=pool_win,
                physical_device_count=16,
                tok_s_per_unit=165.0,
                ttft_ms=400.0,
                tpot_ms=14.0,
                duration_s=120.0,
                scenario="long_context_chat",
            ),
        ]
        SS.atomic_write_json(
            s3_dir / "abba_verdict.json",
            {"schema_version": "rsi.abba_verdict.v1", "trials": trials_m2},
        )
        SS.atomic_write_json(
            s3_dir / "handoff_manifest.json",
            {
                "commit_sha": cand_sha,
                "merged_task_ids": ["t_01"],
                "locked_operating_point": {
                    "candidate_concurrency": 12,
                    "pool_config": pool_win,
                },
                "sha256_checksums": sums,
            },
        )
        r_ok = V.verify_bundle(s3_dir, spec, ls, mode="s3_gate", case_dir=case_dir)
        assert r_ok.passed is True, r_ok.violations

        # Mutation Check 3 (_add_p): FALLBACK_TRIGGERED=1 appearing ONLY in s3_bundle/engine_logs MUST FAIL G13!
        (s3_dir / "engine_logs" / "abba.log").write_text(
            "NEW_KERNEL_HIT=5 FALLBACK_TRIGGERED=1\n", encoding="utf-8"
        )
        r_fb = V.verify_bundle(s3_dir, spec, ls, mode="s3_gate", case_dir=case_dir)
        assert r_fb.passed is False
        assert r_fb.gate_code == C.G13_ACTIVATION_PROOF_UNMET


# ===========================================================================
# 11. rsi/adapters/aiperf.py (5 new helpers + #7766829999 4-group layout/order parity)
# ===========================================================================


class TestAiperfRecordsAnd7766829999Unit:
    """Direct behavior tests for aiperf record/timestamp/outcome helpers and #7766829999 parity."""

    def test_descriptor_row_ts_seconds_span_outcome_counts_and_normalize_records(self) -> None:
        from rsi.adapters import aiperf as AP

        # 1. _is_descriptor_row
        assert AP._is_descriptor_row(
            {"metric": "time_to_first_token", "value": 120.0, "unit": "ms"}
        )
        assert AP._is_descriptor_row({"name": "ttft", "p99": 250.0})
        assert AP._is_descriptor_row({"metric": "itl", "unit": "ms"})
        assert not AP._is_descriptor_row({"metric": "   ", "value": 1.0})
        assert not AP._is_descriptor_row({"value": 1.0, "unit": "ms"})
        assert not AP._is_descriptor_row({"metric": "ttft", "note": "meta"})

        # 2. _parse_ts_seconds (scaled numeric, ISO strings with Z/+00:00, {value, unit} dicts)
        assert AP._parse_ts_seconds(1_500_000_000, 1e-9) == pytest.approx(1.5)
        assert AP._parse_ts_seconds("not_num", 1e-9) is None
        t0 = AP._parse_ts_seconds("2026-01-01T00:00:00Z", None)
        t1 = AP._parse_ts_seconds("2026-01-01T00:01:40+00:00", None)
        assert t0 is not None and t1 is not None
        assert (t1 - t0) == pytest.approx(100.0)
        assert AP._parse_ts_seconds("not-an-iso-ts", None) is None
        assert AP._parse_ts_seconds({"value": 2500.0, "unit": "ms"}, None) == pytest.approx(2.5)
        assert AP._parse_ts_seconds({"avg": 2.0, "unit": "min"}, None) == pytest.approx(120.0)
        assert AP._parse_ts_seconds({"value": 10.0, "unit": "unknown_unit"}, None) is None

        # 3. _measured_timestamp_span (dict layers + records fallback + empty/inverted)
        assert AP._measured_timestamp_span(
            ({"started_at": "2026-01-01T00:00:00Z", "ended_at": "2026-01-01T00:01:40Z"},), []
        ) == pytest.approx(100.0)
        assert AP._measured_timestamp_span(
            (
                {
                    "start_time": {"value": 10.0, "unit": "s"},
                    "end_time": {"value": 70000.0, "unit": "ms"},
                },
            ),
            [],
        ) == pytest.approx(60.0)
        assert AP._measured_timestamp_span(({"start_ms": 1000, "end_ms": 51000},), []) == (
            pytest.approx(50.0)
        )
        rec_ts = [
            {"timing": {"start_time_s": 20.0, "end_time_s": 40.0}},
            {"metrics": {"start_time_s": 10.0, "end_time_s": 90.0}},
        ]
        assert AP._measured_timestamp_span(({},), rec_ts) == pytest.approx(80.0)
        assert AP._measured_timestamp_span(({"start_s": 50.0, "end_s": 50.0},), []) == 0.0

        # 4. _record_outcome_counts
        assert AP._record_outcome_counts(
            [{"is_error": False}, {"is_error": True}, {"is_error": False}]
        ) == (2, 1)
        assert AP._record_outcome_counts(
            [
                {"status": "ok"},
                {"error": "HTTP 500"},
                {"status": "failed"},
                {"status": "succeeded"},
            ]
        ) == (2, 2)
        assert AP._record_outcome_counts([{"status": "pending"}, {"error": "timeout"}]) == (None, 1)
        assert AP._record_outcome_counts([{"ttft": 10.0}]) == (None, None)
        assert AP._record_outcome_counts([]) == (None, None)

        # 5. _normalize_records direct unit conversion, additive sum, non-dict skip & conflict guard
        vals, units = AP._normalize_records(
            [
                "ignored-non-dict",
                {"metric": "output_token_throughput", "value": 1.6, "unit": "ktok/s"},
                {"completion_tokens": 40, "time_to_first_token": {"value": 3.0, "unit": "s"}},
                {"completion_tokens": 60, "time_to_first_token": {"value": 3000.0, "unit": "ms"}},
            ],
            {},
        )
        assert vals["output_token_throughput"] == pytest.approx(1600.0)
        assert vals["time_to_first_token"] == pytest.approx(3000.0)
        assert vals["completion_tokens_sum"] == pytest.approx(100.0)
        assert "ktok/s" in units["output_token_throughput"]
        assert set(units["time_to_first_token"].split(",")) == {"ms", "s"}

        with pytest.raises(C.AdapterSchemaError) as exc_conf:
            AP._normalize_records(
                [
                    {"metric": "output_token_throughput", "value": 1600.0, "unit": "tokens/sec"},
                    {"metric": "output_token_throughput", "value": 2.0, "unit": "ktok/s"},
                ],
                {},
            )
        assert exc_conf.value.code == AP.SCHEMA_CONFLICTING_METRICS

    @pytest.mark.parametrize("layout", ["flat", "nested", "mixed"])
    def test_7766829999_group1_duration_submission_invalid_and_error_rate(
        self, tmp_path: Path, layout: str
    ) -> None:
        from rsi.adapters import aiperf as AP

        base: dict[str, Any] = {
            "schema_version": "1.4",
            "aiperf_version": "0.13.0",
            "is_complete": True,
            "was_cancelled": False,
            "cancelled_request_count": 0,
            "in_flight_at_exit": 0,
            "input_config": {
                "phases": [
                    {"name": "profiling", "kind": "profiling", "duration": 600, "concurrency": 16}
                ]
            },
            "metadata": {"submission_valid": True},
        }
        tps_leaf = {"avg": 1600.0, "unit": "tokens/sec"}
        dur_leaf = {"avg": 510.0, "unit": "sec"}
        err_leaf = {"avg": 2.0, "unit": "%"}

        if layout == "flat":
            payload = {
                **base,
                "output_token_throughput": tps_leaf,
                "benchmark_duration": dur_leaf,
                "request_error_rate": err_leaf,
            }
        elif layout == "nested":
            payload = {
                **base,
                "metrics": {
                    "output_token_throughput": tps_leaf,
                    "benchmark_duration": dur_leaf,
                    "request_error_rate": err_leaf,
                },
            }
        else:
            # Mixed: move output_token_throughput to top level while keeping duration=510s & 2% error nested
            payload = {
                **base,
                "output_token_throughput": tps_leaf,
                "metrics": {
                    "benchmark_duration": dur_leaf,
                    "request_error_rate": err_leaf,
                },
            }

        raw_dir = tmp_path / f"g1_{layout}"
        _write_json(raw_dir / "profile_export_aiperf.json", payload)
        exp = AP.parse_aiperf_export(raw_dir, physical_device_count=8)
        assert exp.concurrency == 16
        assert exp.duration_s == pytest.approx(510.0)
        assert exp.submission_valid is False
        assert exp.error_rate == pytest.approx(0.02)
        assert exp.tok_s_per_unit == pytest.approx(200.0)

    @pytest.mark.parametrize(
        ("row_kind", "reversed_order"),
        [
            ("request_rows", False),
            ("request_rows", True),
            ("descriptor_rows", False),
            ("descriptor_rows", True),
        ],
    )
    def test_7766829999_group2_records_order_independent_units_and_descriptors(
        self, tmp_path: Path, row_kind: str, reversed_order: bool
    ) -> None:
        from rsi.adapters import aiperf as AP

        if row_kind == "request_rows":
            rows: list[dict[str, Any]] = [
                {
                    "output_token_throughput": {"value": 1600.0, "unit": "tokens/sec"},
                    "time_to_first_token": {"value": 3000.0, "unit": "ms"},
                    "is_error": False,
                },
                {
                    "output_token_throughput": {"value": 1.6, "unit": "ktok/s"},
                    "time_to_first_token": {"value": 3.0, "unit": "s"},
                    "is_error": False,
                },
            ]
        else:
            rows = [
                {"metric": "output_token_throughput", "value": 1600.0, "unit": "tokens/sec"},
                {"name": "output_token_throughput", "value": 1.6, "unit": "ktok/s"},
                {"metric": "time_to_first_token", "value": 3000.0, "unit": "ms", "p99": 3200.0},
                {"name": "time_to_first_token", "value": 3.0, "unit": "s", "p99": 3.2},
            ]
        if reversed_order:
            rows = list(reversed(rows))

        payload = {
            "schema_version": "1.4",
            "aiperf_version": "0.13.0",
            "is_complete": True,
            "was_cancelled": False,
            "start_time": "2026-01-01T00:00:00Z",
            "end_time": "2026-01-01T00:10:00Z",
            "records": rows,
        }
        raw_dir = tmp_path / f"g2_{row_kind}_{reversed_order}"
        _write_json(raw_dir / "profile_export_aiperf.json", payload)
        exp = AP.parse_aiperf_export(raw_dir, physical_device_count=8)
        assert exp.tok_s_per_unit == pytest.approx(200.0)
        assert exp.ttft_ms == pytest.approx(3000.0)
        assert exp.duration_s == pytest.approx(600.0)
        if row_kind == "descriptor_rows":
            assert exp.metrics["ttft_p99_ms"] == pytest.approx(3200.0)

    @pytest.mark.parametrize("layout", ["flat", "nested"])
    def test_7766829999_group3_error_rate_counts_and_missing_evidence_nan(
        self, tmp_path: Path, layout: str
    ) -> None:
        from rsi.adapters import aiperf as AP

        def _wrap(metrics_fields: dict[str, Any], extra_top: dict[str, Any] | None = None) -> Path:
            base: dict[str, Any] = {
                "schema_version": "1.4",
                "aiperf_version": "0.13.0",
                "is_complete": True,
                "was_cancelled": False,
                **(extra_top or {}),
            }
            core = {
                "output_token_throughput": {"avg": 1600.0, "unit": "tokens/sec"},
                "benchmark_duration": {"avg": 600.0, "unit": "sec"},
                **metrics_fields,
            }
            payload = {**base, **core} if layout == "flat" else {**base, "metrics": core}
            d = tmp_path / f"g3_{layout}_{len(list(tmp_path.iterdir()))}"
            _write_json(d / "profile_export_aiperf.json", payload)
            return d

        # Case A: 99 completed + 1 error -> 0.01
        d_99_1 = _wrap(
            {"completed_request_count": {"avg": 99, "unit": "requests"}},
            extra_top={"error_summary": [{"error": "timeout", "count": 1}]},
        )
        exp_a = AP.parse_aiperf_export(d_99_1, physical_device_count=8)
        assert exp_a.error_rate == pytest.approx(0.01)
        assert exp_a.metrics["error_rate"] == pytest.approx(0.01)

        # Case B: 98 completed + error_request_count=2 -> 0.02
        d_98_2 = _wrap(
            {
                "completed_request_count": {"avg": 98, "unit": "requests"},
                "error_request_count": 2,
            }
        )
        exp_b = AP.parse_aiperf_export(d_98_2, physical_device_count=8)
        assert exp_b.error_rate == pytest.approx(0.02)
        assert exp_b.metrics["error_rate"] == pytest.approx(0.02)

        # Case C: missing error evidence -> NaN and excluded from metrics dict
        d_none = _wrap({"completed_request_count": {"avg": 100, "unit": "requests"}})
        exp_c = AP.parse_aiperf_export(d_none, physical_device_count=8)
        assert math.isnan(exp_c.error_rate)
        assert "error_rate" not in exp_c.metrics

    @pytest.mark.parametrize("layout", ["flat", "nested"])
    @pytest.mark.parametrize("duration_src", ["explicit_metric", "iso_timestamps"])
    def test_7766829999_group4_strict_output_throughput_ignores_combined_180(
        self, tmp_path: Path, layout: str, duration_src: str
    ) -> None:
        from rsi.adapters import aiperf as AP

        # Input=100, Output=80 (via 8000 total_output_tokens / 100s), Combined=180 -> MUST yield 80, NEVER 180
        metrics_body: dict[str, Any] = {
            "input_token_throughput": {"avg": 100.0, "unit": "tokens/sec"},
            "total_token_throughput": {"avg": 180.0, "unit": "tokens/sec"},
            "token_throughput": {"avg": 180.0, "unit": "tokens/sec"},
            "total_output_tokens": {"value": 8000, "unit": "tokens"},
        }
        top: dict[str, Any] = {
            "schema_version": "1.4",
            "aiperf_version": "0.13.0",
            "is_complete": True,
            "was_cancelled": False,
        }
        if duration_src == "explicit_metric":
            metrics_body["benchmark_duration"] = {"avg": 100.0, "unit": "sec"}
        else:
            top["start_time"] = "2026-01-01T00:00:00Z"
            top["end_time"] = "2026-01-01T00:01:40Z"

        payload = {**top, **metrics_body} if layout == "flat" else {**top, "metrics": metrics_body}
        raw_dir = tmp_path / f"g4_{layout}_{duration_src}"
        _write_json(raw_dir / "profile_export_aiperf.json", payload)
        exp = AP.parse_aiperf_export(raw_dir, physical_device_count=1)
        assert exp.duration_s == pytest.approx(100.0)
        assert exp.total_tok_s == pytest.approx(80.0)
        assert exp.tok_s_per_unit == pytest.approx(80.0)


# ===========================================================================
# 12. rsi/verifier.py (5 pool_config functions + #7766862636 attribution & fallback checks)
# ===========================================================================


class TestVerifierPoolConfigAnd7766862636Unit:
    """Direct unit tests for effective pool_config helpers, G15 pool mismatch, G13 fallback-only, and _base_commit."""

    def test_pool_config_norm_extract_and_mismatch_helpers(self) -> None:
        # _norm_pool_val
        assert V._norm_pool_val(True) is True
        assert V._norm_pool_val(4.0) == 4 and isinstance(V._norm_pool_val(4.0), int)
        assert V._norm_pool_val(1.5) == pytest.approx(1.5)
        assert V._norm_pool_val(" 8 ") == 8
        assert V._norm_pool_val("-2") == -2
        assert V._norm_pool_val(" Prefill ") == "prefill"
        assert V._norm_pool_val({"TP-Size": "4", "dp_size": 8.0, "skip": None}) == {
            "tp": 4,
            "dp": 8,
        }
        assert V._norm_pool_val(["raw"]) == ["raw"]

        # _norm_pool_map
        assert V._norm_pool_map(
            {
                "tensor_parallel_size": "4",
                "data-parallel-size": 8.0,
                "pipeline_parallel": 1,
                "ep_size": "2",
                "unused": None,
            }
        ) == {"tp": 4, "dp": 8, "pp": 1, "ep": 2}

        # _extract_pool_from_dict (explicit pool object vs implicit flat keys)
        assert V._extract_pool_from_dict({"pool_config": {"TP": "4", "DP": 8}, "tp": 99}) == (
            {"tp": 4, "dp": 8},
            True,
        )
        assert V._extract_pool_from_dict(
            {"operating_point": {"pool_config": {"tensor_parallel_size": 8, "dp_size": 4}}}
        ) == ({"tp": 8, "dp": 4}, True)
        assert V._extract_pool_from_dict(
            {"tensor_parallel_size": 8, "dp_size": 4, "custom_role": "Decode", "ignored": 123},
            extra_keys=("custom_role",),
        ) == ({"tp": 8, "dp": 4, "custom_role": "decode"}, False)

        # _pool_mismatch
        assert V._pool_mismatch({}, {"tp": 8}, explicit=True) is False
        assert V._pool_mismatch({"tp": 4, "dp": 8}, {}, explicit=True) is False
        assert V._pool_mismatch({"tp": 4, "dp": 8}, {"tp": 8, "dp": 4}, explicit=False) is True
        assert V._pool_mismatch({"tp": 4, "dp": 8}, {"tp": 4, "dp": 8, "ep": 2}, explicit=True)
        assert not V._pool_mismatch({"tp": 4, "dp": 8}, {"tp": 4, "dp": 8, "ep": 2}, explicit=False)
        assert not V._pool_mismatch({"tp": 4, "dp": 8}, {"tp": 4, "dp": 8}, explicit=True)

    @pytest.mark.parametrize(
        "artifact_kind",
        ["effective_config", "health_endpoints", "client_raw", "engine_logs"],
    )
    def test_verify_effective_pool_config_conflict_g15_and_match_pass(
        self, tmp_path: Path, artifact_kind: str
    ) -> None:
        from rsi.adapters import aiperf as AP

        locked_pool = {"tp": 4, "dp": 8}
        wrong_pool = {"tp": 8, "dp": 4}
        spec = build_case_spec(case_id="pool_chk", node_count=4, devices_per_node=8)
        run_dir = tmp_path / f"run_{artifact_kind}"
        write_formal_run_bundle(
            run_dir,
            commit_c=DEFAULT_BASE_COMMIT,
            reported_device_count=32,
            concurrency=16,
            duration_s=600.0,
        )
        export = AP.parse_aiperf_export(run_dir / "client_raw", physical_device_count=32)
        cache_z = read_json(run_dir / "pre_score_cache_zero.json")
        run_inv = read_json(run_dir / "run_invocation.json")
        run_inv["locked_operating_point"] = {
            "pool_config": locked_pool,
            "candidate_concurrency": 16,
        }

        def _write_artifact(pool: dict[str, int]) -> None:
            if artifact_kind == "effective_config":
                _write_json(
                    run_dir / "effective_config.json", {"pool_config": pool, "concurrency": 16}
                )
            elif artifact_kind == "health_endpoints":
                payload: Any = (
                    {"endpoints": [{"url": "http://127.0.0.1:8000", "pool_config": pool}]}
                    if pool == wrong_pool
                    else [{"url": "http://127.0.0.1:8000", "pool_config": pool}]
                )
                _write_json(run_dir / "health_endpoints.json", payload)
            elif artifact_kind == "client_raw":
                _write_json(
                    run_dir / "client_raw" / "server_meta.json",
                    {"metadata": {"pool_config": pool}},
                )
            else:
                lp = run_dir / "engine_logs" / "startup.jsonl"
                lp.parent.mkdir(parents=True, exist_ok=True)
                lp.write_text(
                    json.dumps({"event": "engine_boot", "pool_config": pool}) + "\n",
                    encoding="utf-8",
                )

        # Mismatched observed pool_config (TP8/DP4 vs locked TP4/DP8) -> violation + G15
        _write_artifact(wrong_pool)
        viols_bad = V.verify_effective_pool_config(
            run_dir, locked_pool=locked_pool, locked_concurrency=16
        )
        assert viols_bad and any("effective pool_config mismatch" in msg for msg in viols_bad)
        fres_bad = V.verify_formal_contract(
            export, cache_z, spec, run_invocation=run_inv, run_dir=run_dir
        )
        assert fres_bad.passed is False
        assert fres_bad.gate_code == C.G15_FORMAL_CONTRACT_VIOLATION

        # Matching observed pool_config (TP4/DP8 == locked TP4/DP8) -> empty violations + PASS
        _write_artifact(locked_pool)
        assert (
            V.verify_effective_pool_config(run_dir, locked_pool=locked_pool, locked_concurrency=16)
            == []
        )
        fres_ok = V.verify_formal_contract(
            export, cache_z, spec, run_invocation=run_inv, run_dir=run_dir
        )
        assert fres_ok.passed is True, fres_ok.violations

        # Early return when no locked pool/concurrency provided & concurrency mismatch branch
        assert V.verify_effective_pool_config(run_dir) == []
        if artifact_kind == "effective_config":
            _write_json(
                run_dir / "effective_config.json", {"pool_config": locked_pool, "concurrency": 32}
            )
            c_viols = V.verify_effective_pool_config(
                run_dir, locked_pool=locked_pool, locked_concurrency=16
            )
            assert any("concurrency mismatch" in m for m in c_viols)
            (run_dir / "effective_config.json").write_text("{bad-json", encoding="utf-8")
            j_viols = V.verify_effective_pool_config(
                run_dir, locked_pool=locked_pool, locked_concurrency=16
            )
            assert any("invalid effective_config.json" in m for m in j_viols)

    def test_7766862636_check_forbidden_fallbacks_only_and_base_commit_conflict(
        self, tmp_path: Path
    ) -> None:
        run_dir = tmp_path / "formal_fb_run"
        elog = run_dir / "engine_logs" / "formal.log"
        elog.parent.mkdir(parents=True, exist_ok=True)

        proof_spec = {
            "proof_type": "log_marker",
            "locator": "POSITIVE_KERNEL_MARKER_NOT_LOGGED",
            "expected_predicate": "count > 0",
            "forbidden_fallbacks": ["FALLBACK_SLOW"],
        }

        # No positive locator log present & no fallback triggered -> PASS
        elog.write_text("INFO engine ready steady_state=1 FALLBACK_SLOW=0\n", encoding="utf-8")
        res_clean = V.check_forbidden_fallbacks_only(run_dir, [proof_spec])
        assert res_clean.activated is True
        assert res_clean.matched_fallbacks == []
        assert res_clean.gate_code is None
        assert V.check_forbidden_fallbacks_only(run_dir, None).activated is True

        # FALLBACK_SLOW=1 appears -> MUST block with G13_ACTIVATION_PROOF_UNMET
        elog.write_text("WARN kernel degraded FALLBACK_SLOW=1\n", encoding="utf-8")
        res_hit = V.check_forbidden_fallbacks_only(run_dir, [proof_spec])
        assert res_hit.activated is False
        assert res_hit.gate_code == C.G13_ACTIVATION_PROOF_UNMET
        assert res_hit.matched_fallbacks == ["FALLBACK_SLOW"]

        # String-form spec also detects FALLBACK_SLOW
        res_str = V.check_forbidden_fallbacks_only(run_dir, "FALLBACK_SLOW")
        assert res_str.activated is False
        assert res_str.gate_code == C.G13_ACTIVATION_PROOF_UNMET

        # daemon._base_commit conflict (commit != commit_sha) MUST raise G15_FORMAL_CONTRACT_VIOLATION
        wm_conflict = {
            "base_trunk": {"commit": DEFAULT_BASE_COMMIT, "commit_sha": DEFAULT_CAND_COMMIT}
        }
        with pytest.raises(C.GateError) as exc_info:
            daemon._base_commit(wm_conflict, {}, {})
        assert exc_info.value.gate_code == C.G15_FORMAL_CONTRACT_VIOLATION

        # Consistent commit / commit_sha (case-insensitive) & fallback section resolution succeed
        wm_same = {
            "base_trunk": {
                "commit": DEFAULT_BASE_COMMIT.lower(),
                "commit_sha": DEFAULT_BASE_COMMIT.upper(),
            }
        }
        assert daemon._base_commit(wm_same, {}, {}) == DEFAULT_BASE_COMMIT.lower()
        assert (
            daemon._base_commit({}, {"working_trunk": {"commit": DEFAULT_CAND_COMMIT}}, {})
            == DEFAULT_CAND_COMMIT
        )


# ===========================================================================
# 13. rsi/wave_scheduler.py (2 profiler ref helpers + #7767182958 8-GPU 4-row quarantine & resume)
# ===========================================================================


class TestWaveSchedulerProfilerAnd7767182958Unit:
    """Direct tests for _collect_declared_paths, _resolve_profiler_ref, and #7767182958 8-GPU quarantine."""

    def test_collect_declared_paths_and_resolve_profiler_ref(self, tmp_path: Path) -> None:
        # 1. _collect_declared_paths
        assert WS._collect_declared_paths(None) == []
        assert WS._collect_declared_paths("client_raw/out.json") == ["client_raw/out.json"]
        assert WS._collect_declared_paths("   ") is None
        assert WS._collect_declared_paths(["a.json", " b.json "]) == ["a.json", "b.json"]
        assert WS._collect_declared_paths(["a.json", ""]) is None
        assert WS._collect_declared_paths([123]) is None
        assert WS._collect_declared_paths({"raw": "a.json", "extra": ["b.json"], "opt": None}) == [
            "a.json",
            "b.json",
        ]
        assert WS._collect_declared_paths({"bad": ""}) is None
        assert WS._collect_declared_paths(42) is None

        # 2. _resolve_profiler_ref
        repo_root = tmp_path / "repo"
        case_dir = repo_root / "cases" / "c_prof"
        task_dir = case_dir / "rounds" / "r1" / "attempt_1" / "module_runs" / "p_01"
        task_dir.mkdir(parents=True)

        task_ev = task_dir / "client_raw" / "trace.json"
        task_ev.parent.mkdir(parents=True)
        task_ev.write_text('{"ok": true}\n', encoding="utf-8")

        case_ev = case_dir / "workload_replay.json"
        case_ev.write_text('{"ok": true}\n', encoding="utf-8")

        outside_ev = tmp_path / "outside_secret.txt"
        outside_ev.write_text("secret\n", encoding="utf-8")

        sym_ev = task_dir / "client_raw" / "sym.json"
        sym_ev.symlink_to(task_ev)

        assert (
            WS._resolve_profiler_ref("", task_dir=task_dir, case_dir=case_dir, repo_root=repo_root)
            is None
        )
        assert (
            WS._resolve_profiler_ref(
                "bad\x00path", task_dir=task_dir, case_dir=case_dir, repo_root=repo_root
            )
            is None
        )
        assert (
            WS._resolve_profiler_ref(
                "client_raw/trace.json", task_dir=task_dir, case_dir=case_dir, repo_root=repo_root
            )
            == task_ev.resolve()
        )
        assert (
            WS._resolve_profiler_ref(
                "workload_replay.json", task_dir=task_dir, case_dir=case_dir, repo_root=repo_root
            )
            == case_ev.resolve()
        )
        assert (
            WS._resolve_profiler_ref(
                str(task_ev), task_dir=task_dir, case_dir=case_dir, repo_root=repo_root
            )
            == task_ev.resolve()
        )
        # Missing, symlink, relative escape, and outside absolute paths all rejected
        assert (
            WS._resolve_profiler_ref(
                "client_raw/missing.json", task_dir=task_dir, case_dir=case_dir, repo_root=repo_root
            )
            is None
        )
        assert (
            WS._resolve_profiler_ref(
                "client_raw/sym.json", task_dir=task_dir, case_dir=case_dir, repo_root=repo_root
            )
            is None
        )
        assert (
            WS._resolve_profiler_ref(
                str(sym_ev), task_dir=task_dir, case_dir=case_dir, repo_root=repo_root
            )
            is None
        )
        assert (
            WS._resolve_profiler_ref(
                str(outside_ev), task_dir=task_dir, case_dir=case_dir, repo_root=repo_root
            )
            is None
        )
        assert (
            WS._resolve_profiler_ref(
                "../../../../../../../outside_secret.txt",
                task_dir=task_dir,
                case_dir=case_dir,
                repo_root=repo_root,
            )
            is None
        )

    def test_execute_wave_profiler_evidence_paths_valid_vs_invalid(self, tmp_path: Path) -> None:
        repo_root = tmp_path / "repo"
        case_dir = repo_root / "cases" / "c_prof_wave"
        round_dir = case_dir / "rounds" / "r1" / "attempt_1"
        round_dir.mkdir(parents=True)
        outside_ev = tmp_path / "outside_escape.log"
        outside_ev.write_text("external data\n", encoding="utf-8")

        spec = build_case_spec(case_id="c_prof_wave", node_count=5, devices_per_node=1)
        _write_json(case_dir / "case_spec.json", spec)
        ls = build_loop_state(case_id="c_prof_wave")
        _write_json(case_dir / "loop_state.json", ls)

        task_specs = [
            {"task_id": "p_valid", "role": C.ROLE_PROFILER},
            {"task_id": "p_missing", "role": C.ROLE_PROFILER},
            {"task_id": "p_empty_file", "role": C.ROLE_PROFILER},
            {"task_id": "p_escape", "role": C.ROLE_PROFILER},
            {"task_id": "p_empty_json", "role": C.ROLE_PROFILER},
        ]
        pools = [
            C.NodePool(f"pool_{i}", t["task_id"], [f"node-{i + 1:02d}"], 1, [])
            for i, t in enumerate(task_specs)
        ]

        def _invoke(task: dict[str, Any], round_dir: Path, client_raw_dir: Path, **_kw: Any):
            tid = str(task["task_id"])
            tdir = round_dir / "module_runs" / tid
            raw_ok = client_raw_dir / "raw_ok.json"
            raw_ok.write_text('{"bw_gb_s": 900.0}\n', encoding="utf-8")

            if tid == "p_empty_json":
                _write_json(tdir / "worker_result.json", {})
                return {"status": "COMPLETED", "exit_code": 0}

            ev_paths: list[str]
            if tid == "p_valid":
                ev_paths = ["client_raw/raw_ok.json"]
            elif tid == "p_missing":
                ev_paths = ["client_raw/does_not_exist.json"]
            elif tid == "p_empty_file":
                empty_f = client_raw_dir / "zero_bytes.json"
                empty_f.write_text("", encoding="utf-8")
                ev_paths = ["client_raw/zero_bytes.json"]
            else:
                ev_paths = [str(outside_ev)]

            _write_json(
                tdir / "worker_result.json",
                {
                    "task_id": tid,
                    "status": "PASS",
                    "performance_summary": {"bw_gb_s": 900.0},
                    "evidence_paths": ev_paths,
                },
            )
            return {"status": "COMPLETED", "exit_code": 0}

        def _clean_ok(nodes: list[str], **_kw: Any) -> dict[str, Any]:
            return {
                "logs_pulled": True,
                "postrun_devices": [
                    {
                        "node_id": n,
                        "device_index": 0,
                        "mem_used_mib": 0,
                        "active_pids": [],
                        "health_ok": True,
                        "clean_verified": True,
                    }
                    for n in nodes
                ],
            }

        report = asyncio.run(
            WS.execute_wave(
                case_dir,
                round_dir,
                task_specs,
                pools,
                invoke_fn=_invoke,
                cluster_exec_fn=_clean_ok,
                spec=spec,
                loop_state=ls,
                repo_root=repo_root,
            )
        )
        assert report.succeeded == ["p_valid"]
        assert set(report.failed) == {"p_missing", "p_empty_file", "p_escape", "p_empty_json"}

    @pytest.mark.parametrize(
        "row_case",
        [
            "row1_8th_gpu_busy",
            "row2_no_pid_nonzero_mem",
            "row3_only_7_idle_missing_8th",
            "row4_all_8_idle",
        ],
    )
    def test_7767182958_eight_gpu_four_row_quarantine_and_resume_dispatch(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, row_case: str
    ) -> None:
        def _device_rows(node_id: str, mode: str) -> list[dict[str, Any]]:
            idle = [
                {
                    "node_id": node_id,
                    "device_index": idx,
                    "mem_used_mib": 0,
                    "active_pids": [],
                    "health_ok": True,
                    "clean_verified": True,
                }
                for idx in range(7)
            ]
            if mode == "row3_only_7_idle_missing_8th":
                return idle
            if mode == "row1_8th_gpu_busy":
                last = {
                    "node_id": node_id,
                    "device_index": 7,
                    "mem_used_mib": 4096,
                    "active_pids": [4242],
                    "health_ok": True,
                    "clean_verified": False,
                }
            elif mode == "row2_no_pid_nonzero_mem":
                last = {
                    "node_id": node_id,
                    "device_index": 7,
                    "mem_used_mib": 512,
                    "active_pids": [],
                    "health_ok": True,
                    "clean_verified": False,
                }
            else:
                last = {
                    "node_id": node_id,
                    "device_index": 7,
                    "mem_used_mib": 0,
                    "active_pids": [],
                    "health_ok": True,
                    "clean_verified": True,
                }
            return [*idle, last]

        case_id = f"case_q8_{row_case}"
        h = FakeClusterHarness(
            tmp_path / row_case,
            case_id=case_id,
            node_ids=("node-01", "node-02"),
            devices_per_node=8,
        )
        init_res = daemon.run_s0_freeze(h.case_dir, h.build_seed_spec_file(), h.seal_root)
        hooks = h.make_daemon_hooks()

        # Run S1 cleanly so cluster_model_recon.json (2 nodes x 8 GPUs) and Y0 baseline exist
        asyncio.run(
            daemon.run_s1_prepare(
                h.case_dir,
                init_res["case_spec"],
                init_res["loop_state"],
                repo_root=h.repo_root,
                seal_root=h.seal_root,
                hooks=hooks,
            )
        )

        # Seed node-02 as initially quarantined in loop_state.json and re-seal HMAC
        ls = read_json(h.case_dir / "loop_state.json")
        ls["quarantined_nodes"] = ["node-02"]
        SS.atomic_write_json(h.case_dir / "loop_state.json", ls)
        SS.seal_case(h.case_dir, h.seal_root, ls["case_instance_id"])

        # Schedule 2 single-node worker tasks per S2 wave so healthy vs recovered node dispatch is observable
        def _plan_two_workers(req: dict[str, Any]) -> dict[str, Any]:
            tid_plan = str(req["task_id"])
            parts = tid_plan.split("_")
            rnd, att = int(parts[0][1:]), int(parts[1][1:])
            rdir = h.case_dir / "rounds" / f"r{rnd}" / f"attempt_{att}"
            proof = {
                "proof_type": "metric_counter",
                "locator": "ACTIVATION_HIT",
                "expected_predicate": "> 0",
                "forbidden_fallbacks": ["FALLBACK_TRIGGERED"],
            }
            manifest = {
                "schema_version": "rsi.wave_manifest.v1",
                "case_id": case_id,
                "round": rnd,
                "attempt": att,
                "s2_mode": C.S2_MODE_DEV_OPT,
                "round_intent": C.INTENT_PERF_OPT,
                "base_trunk": {"commit": h.base_commit},
                "tasks": [
                    {
                        "task_id": f"r{rnd}_a{att}_t01",
                        "role": C.ROLE_WORKER,
                        "tier": C.TIER_MEDIUM,
                        "status": "PENDING",
                        "node_count_requested": 1,
                        "pixelwise_exact": True,
                        "activation_proof": proof,
                        "kb_domains": ["decode"],
                        "kb_ids": [],
                    },
                    {
                        "task_id": f"r{rnd}_a{att}_t02",
                        "role": C.ROLE_WORKER,
                        "tier": C.TIER_MEDIUM,
                        "status": "PENDING",
                        "node_count_requested": 1,
                        "pixelwise_exact": True,
                        "activation_proof": proof,
                        "kb_domains": ["decode"],
                        "kb_ids": [],
                    },
                ],
            }
            _write_json(rdir / "wave_manifest.json", manifest)
            return {"tool_calls_count": 2, "artifacts_ready": True}

        h.set_task_handler("r1_a1_architect_plan", _plan_two_workers)
        h.set_task_handler("r1_a2_architect_plan", _plan_two_workers)

        probe_calls: list[tuple[str, list[str]]] = []

        def _cluster_exec(
            *,
            nodes: list[str],
            case_id: str,
            run_tag: str,
            engine_log_dir: Path,
            action: str = "cleanup_and_probe",
        ) -> dict[str, Any]:
            _ = (case_id, run_tag)
            engine_log_dir.mkdir(parents=True, exist_ok=True)
            probe_calls.append((action, list(nodes)))
            rows: list[dict[str, Any]] = []
            for nid in nodes:
                mode = row_case if nid == "node-02" else "row4_all_8_idle"
                rows.extend(_device_rows(nid, mode))
            return {"logs_pulled": True, "postrun_devices": rows}

        hooks.cluster_exec_fn = _cluster_exec

        # Wave 1: normal reprobe + S2 dispatch
        inv_before_1 = len(h.invocations)
        s2_a1 = asyncio.run(
            daemon.run_s2_wave(
                h.case_dir,
                1,
                1,
                s2_mode=C.S2_MODE_DEV_OPT,
                repo_root=h.repo_root,
                seal_root=h.seal_root,
                hooks=hooks,
            )
        )
        assert ("probe_only", ["node-02"]) in probe_calls
        w1 = [r for r in h.invocations[inv_before_1:] if r.role == C.ROLE_WORKER]
        assert len(w1) == 2
        assert len(s2_a1.approved_task_ids) == 2
        ls_after_1 = read_json(h.case_dir / "loop_state.json")

        if row_case == "row4_all_8_idle":
            # Row 4: all 8 GPUs zeroed -> node-02 auto-unquarantined and receives real worker dispatch
            assert ls_after_1["quarantined_nodes"] == []
            dispatched_nodes = {tuple(r.allowed_nodes) for r in w1}
            assert dispatched_nodes == {("node-01",), ("node-02",)}
            return

        # Rows 1, 2, 3: node-02 stays quarantined; all workers dispatched ONLY to healthy node-01
        assert ls_after_1["quarantined_nodes"] == ["node-02"]
        assert all(r.allowed_nodes == ["node-01"] for r in w1)

        # Now run real `cli.main(["resume", ...])` and launch the next S2 wave -> node-02 STILL quarantined
        monkeypatch.setenv("RSI_REPO_ROOT", str(h.repo_root))
        monkeypatch.setenv("RSI_SEAL_ROOT", str(h.seal_root))
        monkeypatch.delenv(C.ENV_ROLE, raising=False)
        rc_resume = cli.main(["resume", "--case", case_id])
        assert rc_resume == 0
        assert read_json(h.case_dir / "loop_state.json")["quarantined_nodes"] == ["node-02"]

        inv_before_2 = len(h.invocations)
        s2_a2 = asyncio.run(
            daemon.run_s2_wave(
                h.case_dir,
                1,
                2,
                s2_mode=C.S2_MODE_DEV_OPT,
                repo_root=h.repo_root,
                seal_root=h.seal_root,
                hooks=hooks,
            )
        )
        w2 = [r for r in h.invocations[inv_before_2:] if r.role == C.ROLE_WORKER]
        assert len(w2) == 2
        assert len(s2_a2.approved_task_ids) == 2
        assert read_json(h.case_dir / "loop_state.json")["quarantined_nodes"] == ["node-02"]
        assert all(r.allowed_nodes == ["node-01"] for r in w2)


class TestRound5And6Regressions:
    """Explicit regressions for #7768882582 and #7769091948."""

    def test_auditor_zero_memory_followup_never_passes_r_and_two_turn_atif_count(
        self, tmp_path: Path, repo_root: Path, case_dir: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # 1. Multi-turn ATIF export: turn 1 had 3 tools, turn 2 (after last user step) had 0 tools -> 0!
        steps_2turn = [
            {"source": "user", "message": "Turn 1"},
            {
                "source": "agent",
                "tool_calls": [{"name": "read"}, {"name": "exec"}, {"name": "write"}],
            },
            {"source": "user", "message": "Turn 2 resume"},
            {"source": "agent", "message": "READY", "tool_calls": []},
        ]
        assert AR._count_current_turn_atif_tools(steps_2turn) == 0

        # 2. Auditor empty-tool retry MUST NEVER pass `-r` even if ATIF returned a session_id!
        rec_f = tmp_path / "aud_calls.jsonl"
        fake_cli = tmp_path / "fake_aud_cli.py"
        fake_cli.write_text(
            f"#!{sys.executable}\n"
            "import json, pathlib, sys\n"
            "argv = sys.argv[1:]\n"
            f"pathlib.Path({str(rec_f)!r}).open('a', encoding='utf-8').write(json.dumps(argv) + '\\n')\n"
            "if '--export' in argv:\n"
            "    i = argv.index('--export')\n"
            "    pathlib.Path(argv[i + 1]).write_text(json.dumps("
            "{'schema_version': 'ATIF-v1.7', 'session_id': 'aud-sid-99', 'steps': [{'source': 'user'}, {'source': 'agent', 'tool_calls': []}]}), 'utf-8')\n"
            "print('READY')\n",
            encoding="utf-8",
        )
        fake_cli.chmod(0o755)
        monkeypatch.setenv("RSI_AGENT_CLI", str(fake_cli))
        monkeypatch.delenv("RSI_PERMISSION_MODE", raising=False)
        monkeypatch.delenv("RSI_RESPECT_WORKSPACE_TRUST", raising=False)

        env_p = AR.build_dispatch_envelope(
            case_dir,
            task_id="s4_aud",
            role=C.ROLE_AUDITOR,
            tier=C.TIER_HEAVY,
            stage=C.S4_FORMAL,
            s2_mode=None,
            round_intent=None,
            input_paths=[],
            kb_nav={},
            tool_docs=[],
            output_paths=[str(case_dir / "audit_receipt.json")],
            verify_cmd=None,
        )
        res = asyncio.run(
            AR.invoke_agent(
                case_dir=case_dir,
                role=C.ROLE_AUDITOR,
                tier=C.TIER_HEAVY,
                task_id="s4_aud",
                envelope_path=env_p,
                output_paths=[str(case_dir / "audit_receipt.json")],
            )
        )
        logged_argvs = [json.loads(ln) for ln in rec_f.read_text("utf-8").splitlines()]
        assert len(logged_argvs) == 3  # Initial + 2 followups
        for call_argv in logged_argvs:
            assert "-r" not in call_argv and "--resume" not in call_argv
            assert "--prompt-file" in call_argv
            assert "--respect-workspace-trust" not in call_argv
            pm_i = call_argv.index("--permission-mode")
            assert call_argv[pm_i + 1] == "dangerous"
            assert "--sandbox" not in call_argv
        assert res.session_id == ""

    def test_audited_export_whitelist_and_synonymous_pool_conflict_and_missing_ttft(
        self, tmp_path: Path
    ) -> None:
        from rsi import verifier as V
        from rsi.adapters import aiperf
        from tests.conftest import build_case_spec
        from tests.fake_cluster_harness import write_aiperf_export

        # 1. Late un-audited profile_export_aiperf.json=180 MUST NOT override audited summary.json=80
        rdir = tmp_path / "s4_run"
        craw = rdir / "client_raw"
        craw.mkdir(parents=True)
        sha = "b" * 40
        p_init = write_aiperf_export(
            craw, tok_s_per_unit=80.0, physical_device_count=8, concurrency=16
        )
        p_init.rename(craw / "summary.json")
        SS.atomic_write_json(
            rdir / "meta_and_git.json", {"commit_c": sha, "physical_device_count": 8}
        )
        SS.atomic_write_json(
            rdir / "run_invocation.json",
            {
                "commit_c": sha,
                "physical_device_count": 8,
                "env": {"RSI_DISABLE_CLIENT_WARMUP": "1"},
            },
        )
        SS.atomic_write_json(rdir / "pre_score_cache_zero.json", {"cached_tokens": 0})
        fsha = {
            "meta_and_git.json": SS._sha256_file(rdir / "meta_and_git.json"),
            "run_invocation.json": SS._sha256_file(rdir / "run_invocation.json"),
            "pre_score_cache_zero.json": SS._sha256_file(rdir / "pre_score_cache_zero.json"),
            "client_raw/summary.json": SS._sha256_file(craw / "summary.json"),
        }
        SS.atomic_write_json(
            rdir / "audit_receipt.json",
            {"verdict": "PASS", "commit_c": sha, "files_sha256": fsha},
        )
        # Drop an un-audited decoy export with higher priority filename & 180 tok/s/gpu!
        write_aiperf_export(
            craw,
            tok_s_per_unit=180.0,
            physical_device_count=8,
            concurrency=16,
        )
        spec = build_case_spec(
            case_id="c_aud",
            node_count=1,
            devices_per_node=8,
            sla_tiers=[{"metric": "ttft_ms", "op": "lte", "threshold": 2000.0, "unit": "ms"}],
        )
        vres = V.verify_bundle(rdir, spec, {}, mode="formal_e2e", case_dir=tmp_path)
        assert vres.passed is True
        assert vres.metrics["tok_s_per_unit"] == pytest.approx(80.0)

        # 2. Synonymous keys {"tensor_parallel_size": 8, "tp": 4} fail in BOTH key orders!
        for idx, d in enumerate(
            (
                {"tensor_parallel_size": 8, "tp": 4, "dp": 8},
                {"tp": 4, "tensor_parallel_size": 8, "dp": 8},
            )
        ):
            eff_dir = tmp_path / f"eff_{idx}"
            eff_dir.mkdir(parents=True, exist_ok=True)
            (eff_dir / "effective_config.json").write_text(json.dumps(d), encoding="utf-8")
            errs = V.verify_effective_pool_config(eff_dir, locked_pool={"tp": 4, "dp": 8})
            assert errs, f"Failed to detect synonymous conflict in {d}"

        # 3. Missing required TTFT must NOT default to 0.0 ms and pass SLA!
        no_ttft_dir = tmp_path / "no_ttft"
        no_ttft_dir.mkdir()
        (no_ttft_dir / "summary.json").write_text(
            json.dumps(
                {
                    "benchmark_duration": {"value": 600.0, "unit": "s"},
                    "output_token_throughput": {"value": 800.0, "unit": "tokens/s"},
                    "request_count": 100,
                    "completed_request_count": 100,
                    "warmup_request_count": 0,
                    "cancelled_request_count": 0,
                    "was_cancelled": False,
                    "is_complete": True,
                }
            ),
            encoding="utf-8",
        )
        exp_no_ttft = aiperf.parse_aiperf_export(no_ttft_dir, physical_device_count=8)
        assert "ttft_ms" not in exp_no_ttft.metrics
        assert V.evaluate_sla_tiers(exp_no_ttft.metrics, spec) is False

    def test_round7_merge_consensus_five_points(self, tmp_path: Path) -> None:
        from rsi import verifier as V
        from rsi.adapters import aiperf
        from tests.conftest import build_case_spec
        from tests.fake_cluster_harness import FakeClusterHarness

        # 1. AIPerf 0.12.0/0.13.0 log normal drain: mid-run in_flight=8 then completed==sent -> 0!
        drain_dir = tmp_path / "drain_012"
        (drain_dir / "logs").mkdir(parents=True)
        (drain_dir / "summary.json").write_text(
            json.dumps(
                {
                    "benchmark_duration": {"value": 600.0, "unit": "s"},
                    "output_token_throughput": {"value": 800.0, "unit": "tokens/s"},
                    "ttft": {"value": 450.0, "unit": "ms"},
                    "request_count": 50,
                    "completed_request_count": 50,
                    "warmup_request_count": 0,
                    "cancelled_request_count": 0,
                    "was_cancelled": False,
                    "is_complete": True,
                }
            ),
            encoding="utf-8",
        )
        (drain_dir / "logs" / "aiperf.log").write_text(
            "Phase p1 (profiling) started\n"
            "sending complete | sent=50, completed=42, in_flight=8\n"
            "Phase p1 (profiling) complete | completed=50, cancelled=0, errors=0 | All credits completed\n",
            encoding="utf-8",
        )
        exp_ok = aiperf.parse_aiperf_export(drain_dir, physical_device_count=8)
        assert exp_ok.in_flight_at_exit == 0

        # 2. Mixed-node probe: node-A 8/8 clean, node-B 7/8 incomplete -> quarantines ONLY node-B!
        q_mix: set[str] = set()
        rcpt_mix = asyncio.run(
            WS.verify_node_clean_or_quarantine(
                ["node-A", "node-B"],
                case_id="mix",
                run_tag="tag_mix",
                engine_log_dir=tmp_path / "el",
                quarantined_nodes=q_mix,
                cluster_exec_fn=lambda nodes, **kw: {
                    "ok": False,
                    "cleanup_succeeded": True,
                    "probe_succeeded": False,
                    "node_probe_succeeded": {"node-A": True, "node-B": False},
                    "postrun_devices": [
                        {
                            "node_id": "node-A",
                            "device_index": i,
                            "mem_used_mib": 0,
                            "active_pids": [],
                            "health_ok": True,
                            "clean_verified": True,
                        }
                        for i in range(8)
                    ]
                    + [
                        {
                            "node_id": "node-B",
                            "device_index": i,
                            "mem_used_mib": 0,
                            "active_pids": [],
                            "health_ok": True,
                            "clean_verified": False,
                        }
                        for i in range(7)
                    ],
                },
                spec=build_case_spec(case_id="mix", node_count=2, devices_per_node=8),
            )
        )
        assert rcpt_mix.clean_nodes == ["node-A"]
        assert q_mix == {"node-B"}

        # 3. Profiler cross-task task_id spoofing rejected:
        pdir = tmp_path / "rounds" / "r1" / "attempt_1" / "module_runs" / "p_batch8"
        (pdir / "client_raw").mkdir(parents=True)
        (pdir / "client_raw" / "raw.json").write_text('{"x": 1}', encoding="utf-8")
        assert (
            WS._verify_profiler_deliverable(
                pdir,
                {
                    "task_id": "p_batch4",
                    "status": "PASS",
                    "performance_summary": {"bw": 1.0},
                    "evidence_paths": ["client_raw/raw.json"],
                },
                case_dir=tmp_path,
            )
            is False
        )

        # 4. Existing frozen_base.jsonl MUST ALWAYS enforce paired 98% check even if y0_status == NOT_RUNNABLE!
        acc_cdir = tmp_path / "acc_case"
        (acc_cdir / "accuracy").mkdir(parents=True)
        r_acc = acc_cdir / "s3_b"
        r_acc.mkdir(parents=True)
        qids = [f"q{i}" for i in range(16)]
        SS.atomic_write_json(
            acc_cdir / "accuracy_subset_lock.json",
            {
                "full_question_ids": qids,
                "min_question_ids": qids,
                "gold_labels": dict.fromkeys(qids, "42"),
            },
        )
        # Base got 16/16 (100%); candidate gets 14/16 (87.5% >= 70% gold, but < 98% paired -> MUST FAIL G14!)
        (acc_cdir / "accuracy" / "frozen_base.jsonl").write_text(
            "\n".join(
                json.dumps(
                    {
                        "question_id": q,
                        "response_text": "The answer is 42.",
                        "decode_tokens": 5,
                        "ignore_eos": False,
                    }
                )
                for q in qids
            )
            + "\n",
            encoding="utf-8",
        )
        (r_acc / "full_accuracy.jsonl").write_text(
            "\n".join(
                json.dumps(
                    {
                        "question_id": q,
                        "response_text": "The answer is 42." if i < 14 else "Wrong 0.",
                        "decode_tokens": 5,
                        "ignore_eos": False,
                    }
                )
                for i, q in enumerate(qids)
            )
            + "\n",
            encoding="utf-8",
        )
        spec_acc = build_case_spec(case_id="acc_case", node_count=1, devices_per_node=8)
        ag_res = V.verify_accuracy_gates(
            r_acc,
            spec_acc,
            {"y0_status": C.Y0_NOT_RUNNABLE},
            mode="s3_gate",
            case_dir=acc_cdir,
        )
        assert ag_res.passed is False
        assert ag_res.gate_code == C.G14_ACCURACY_OR_TAU_FAILED

        # 5. S1 empty client_raw/logs/ subdir before client ran -> repairs & runs client ONCE;
        #    already-invoked client -> NEVER runs 2nd client benchmark!
        h_emp = FakeClusterHarness(tmp_path / "s1_emp", case_id="s1_emp")
        init_e = daemon.run_s0_freeze(h_emp.case_dir, h_emp.build_seed_spec_file(), h_emp.seal_root)
        hk_e = h_emp.make_daemon_hooks()
        orig_f = hk_e.formal_exec_fn
        assert orig_f is not None
        client_runs = 0

        def _pre_client_empty_logs(**kw: Any) -> dict[str, Any]:
            nonlocal client_runs
            rdir: Path = kw["run_dir"]
            if not (h_emp.case_dir / "y0_bundle" / ".fixed_flag").exists():
                (rdir / "client_raw" / "logs").mkdir(parents=True, exist_ok=True)
                raise RuntimeError("engine_launch failed before client")
            client_runs += 1
            return orig_f(**kw)

        hk_e.formal_exec_fn = _pre_client_empty_logs
        h_emp.set_task_handler(
            "s1_e2e_y0_fix",
            lambda _req: (
                (h_emp.case_dir / "y0_bundle" / ".fixed_flag").write_text("1", "utf-8"),
                {"tool_calls_count": 1, "artifacts_ready": True},
            )[1],
        )
        out_e = asyncio.run(
            daemon.run_s1_prepare(
                h_emp.case_dir,
                init_e["case_spec"],
                init_e["loop_state"],
                repo_root=h_emp.repo_root,
                seal_root=h_emp.seal_root,
                hooks=hk_e,
            )
        )
        assert out_e.y0_status == C.Y0_READY
        assert client_runs == 1

        # Subcheck 5b: when client ALREADY invoked in attempt 1, refuses 2nd client run (client_runs == 1)!
        h_inv = FakeClusterHarness(tmp_path / "s1_inv", case_id="s1_inv")
        init_i = daemon.run_s0_freeze(h_inv.case_dir, h_inv.build_seed_spec_file(), h_inv.seal_root)
        hk_i = h_inv.make_daemon_hooks()
        inv_client_runs = 0
        esc_prompt_seen: dict[str, str] = {}

        def _invoked_incomplete(**kw: Any) -> dict[str, Any]:
            nonlocal inv_client_runs
            inv_client_runs += 1
            rdir: Path = kw["run_dir"]
            (rdir / "client_raw").mkdir(parents=True, exist_ok=True)
            (rdir / "client_raw" / "partial_req.jsonl").write_text('{"req": 1}\n', "utf-8")
            raise RuntimeError("client exited mid-stream")

        def _arch_escalation_failed(req: dict[str, Any]) -> dict[str, Any]:
            # Stock engine already booted & formal client started before exiting mid-stream;
            # under Y0_ESCALATION semantics report FAILED rather than fabricating NOT_RUNNABLE.
            esc_prompt_seen["prompt_text"] = str(req.get("prompt_text") or "")
            esc_path = next(
                (
                    Path(p)
                    for p in req.get("output_paths", [])
                    if Path(p).name == "y0_escalation_decision.json"
                ),
                h_inv.case_dir / "y0_escalation_decision.json",
            )
            SS.atomic_write_json(
                esc_path,
                {
                    "y0_status": "FAILED",
                    "reason": (
                        "Formal client already started and exited mid-stream "
                        "(y0_run/client_raw/partial_req.jsonl); stock engine is runnable."
                    ),
                },
            )
            return {"tool_calls_count": 2, "artifacts_ready": True}

        h_inv.set_task_handler("s1_architect_y0_escalation", _arch_escalation_failed)
        hk_i.formal_exec_fn = _invoked_incomplete
        with pytest.raises(RuntimeError, match="client invocation"):
            asyncio.run(
                daemon.run_s1_prepare(
                    h_inv.case_dir,
                    init_i["case_spec"],
                    init_i["loop_state"],
                    repo_root=h_inv.repo_root,
                    seal_root=h_inv.seal_root,
                    hooks=hk_i,
                )
            )
        assert inv_client_runs == 1
        assert not any(r.task_id == "s1_e2e_y0_fix" for r in h_inv.invocations)
        assert any(r.task_id == "s1_architect_y0_escalation" for r in h_inv.invocations)
        assert "after formal client invocation in attempt 1" in esc_prompt_seen.get(
            "prompt_text", ""
        )
        assert read_json(h_inv.case_dir / "loop_state.json").get("y0_status") != C.Y0_NOT_RUNNABLE
        assert not (h_inv.case_dir / "y0_run" / "y0_record.json").exists()
        assert daemon._ledger_has_y0(h_inv.case_dir) is False

    def test_round8_all_four_real_paths_and_live_telemetry(
        self, tmp_path: Path, repo_root: Path
    ) -> None:
        from rsi.adapters import aiperf
        from tests.conftest import build_case_spec
        from tests.fake_cluster_harness import FakeClusterHarness

        real_repo = Path(__file__).resolve().parent.parent
        # 1. Real sample_run_01 fixture into _y0_has_completed_inference (no AttributeError!)
        real_craw = (
            real_repo / "tests" / "fixtures" / "real_exports" / "sample_run_01" / "client_raw"
        )
        spec8 = build_case_spec(case_id="r8", node_count=1, devices_per_node=8)
        assert daemon._y0_has_completed_inference(real_craw, spec8) is True

        # 2. Comma-grouped `sent=1,000, completed=992, in_flight=8` -> `completed=1,000` -> 0 in-flight!
        d_comma = tmp_path / "comma_drain"
        (d_comma / "logs").mkdir(parents=True)
        (d_comma / "summary.json").write_text(
            json.dumps(
                {
                    "benchmark_duration": {"value": 600.0, "unit": "s"},
                    "output_token_throughput": {"value": 800.0, "unit": "tokens/s"},
                    "ttft": {"value": 400.0, "unit": "ms"},
                    "request_count": 1000,
                    "completed_request_count": 1000,
                    "warmup_request_count": 0,
                    "cancelled_request_count": 0,
                    "was_cancelled": False,
                    "is_complete": True,
                }
            ),
            encoding="utf-8",
        )
        (d_comma / "logs" / "aiperf.log").write_text(
            "Phase p1 (profiling) started\n"
            "sending complete | sent=1,000, completed=992, in_flight=8\n"
            "Phase p1 (profiling) complete | completed=1,000, cancelled=0, errors=0\n",
            encoding="utf-8",
        )
        assert aiperf.parse_aiperf_export(d_comma, physical_device_count=8).in_flight_at_exit == 0

        # 3. Real subprocess `managed_cluster_exec.py --probe-only` -> `verify_node_clean_or_quarantine`
        #    in BOTH directions (positive: B exit 2 spares A; negative: A exit 2 + B 7/8 isolates BOTH!)
        jump_sh = tmp_path / "jump_exec.py"
        jump_sh.write_text(
            f"#!{sys.executable}\n"
            "import subprocess, sys\n"
            "# sys.argv: [jump_exec.py, node, cmd]\n"
            "node, cmd = sys.argv[1], sys.argv[2]\n"
            "r = subprocess.run(cmd, shell=True, env={**__import__('os').environ, 'TEST_NODE': node})\n"
            "sys.exit(r.returncode)\n",
            encoding="utf-8",
        )
        jump_sh.chmod(0o755)
        all8_idle = (
            "python3 -c \"import json; print(json.dumps([{'device_index': i, 'mem_used_mib': 0} "
            'for i in range(8)]))"'
        )
        # Direction A: node-A & node-B 8/8 idle, node-A active_probe ok, node-B active_probe exit 2 -> ONLY node-B quarantined!
        act_b_fail = (
            'python3 -c "import os, sys; '
            "sys.exit(2) if os.environ['TEST_NODE']=='node-B' else print('{\\\"run_active\\\": false}')\""
        )
        q_pos: set[str] = set()
        rcpt_pos = asyncio.run(
            WS.verify_node_clean_or_quarantine(
                ["node-A", "node-B"],
                case_id="r8_pos",
                run_tag="r8_pos",
                engine_log_dir=tmp_path / "el_pos",
                quarantined_nodes=q_pos,
                jump_cmd_template=f"{jump_sh} {{node}} {{cmd}}",
                idle_probe_cmd=all8_idle,
                spec={
                    **build_case_spec(case_id="r8_pos", node_count=2, devices_per_node=8),
                    "cluster": {"active_probe_cmd": act_b_fail},
                },
                repo_root=real_repo,
                action="probe_only",
            )
        )
        assert rcpt_pos.clean_nodes == ["node-A"]
        assert q_pos == {"node-B"}

        # Direction B: node-A active_probe exit 2, node-B reports only 7/8 GPUs -> BOTH quarantined!
        idle_b_7 = (
            "python3 -c \"import json, os; n = 7 if os.environ['TEST_NODE']=='node-B' else 8; "
            "print(json.dumps([{'device_index': i, 'mem_used_mib': 0} for i in range(n)]))\""
        )
        act_a_fail = (
            'python3 -c "import os, sys; '
            "sys.exit(2) if os.environ['TEST_NODE']=='node-A' else print('{\\\"run_active\\\": false}')\""
        )
        q_neg: set[str] = set()
        rcpt_neg = asyncio.run(
            WS.verify_node_clean_or_quarantine(
                ["node-A", "node-B"],
                case_id="r8_neg",
                run_tag="r8_neg",
                engine_log_dir=tmp_path / "el_neg",
                quarantined_nodes=q_neg,
                jump_cmd_template=f"{jump_sh} {{node}} {{cmd}}",
                idle_probe_cmd=idle_b_7,
                spec={
                    **build_case_spec(case_id="r8_neg", node_count=2, devices_per_node=8),
                    "cluster": {"active_probe_cmd": act_a_fail},
                },
                repo_root=real_repo,
                action="probe_only",
            )
        )
        assert rcpt_neg.clean_nodes == []
        assert q_neg == {"node-A", "node-B"}

        # 4. S1 parallel re-entry + live RUNNING/node_leases handoff/trace_tokens/board extras verification!
        h_p = FakeClusterHarness(tmp_path / "s1_par", case_id="s1_par")
        init_p = daemon.run_s0_freeze(h_p.case_dir, h_p.build_seed_spec_file(), h_p.seal_root)
        hk_p = h_p.make_daemon_hooks()
        in_flight_snapshots: list[dict[str, Any]] = []
        profiler_leases_snapshots: list[dict[str, Any]] = []
        y0_formal_leases_snapshots: list[dict[str, Any]] = []
        arch_attempts = 0
        e2e_attempts = 0
        orig_runner = hk_p.backend_runner
        orig_formal_s1 = hk_p.formal_exec_fn
        assert orig_runner is not None
        assert orig_formal_s1 is not None

        def _custom_arch(req: dict[str, Any]) -> dict[str, Any]:
            nonlocal arch_attempts
            arch_attempts += 1
            if arch_attempts == 1:
                (h_p.case_dir / "s1_architecture.md").write_text("# Partial draft\n", "utf-8")
                return {
                    "status": "FAILED",
                    "exit_code": 1,
                    "error": "boom",
                    "artifacts_ready": False,
                }
            (h_p.case_dir / "dispatches" / "s1_architect_trace.json").write_text(
                json.dumps(
                    {
                        "steps": [{"source": "agent", "metrics": {"prompt_tokens": 54321}}],
                        "final_metrics": {"total_prompt_tokens": 654321},
                    }
                ),
                "utf-8",
            )
            write_s1_design(h_p.case_dir)
            return {"tool_calls_count": 2, "artifacts_ready": True}

        async def _spy_runner(req: dict[str, Any]) -> Any:
            nonlocal e2e_attempts
            tid_req = req.get("task_id")
            if tid_req == "s1_profiler":
                profiler_leases_snapshots.append(read_json(h_p.case_dir / "node_leases.json"))
            if tid_req == "s1_e2e_y0":
                e2e_attempts += 1
                in_flight_snapshots.append(
                    {
                        "sessions": read_json(h_p.case_dir / "agent_sessions.json"),
                        "leases": read_json(h_p.case_dir / "node_leases.json"),
                    }
                )
            return await AR._maybe_await(orig_runner(req))

        def _spy_formal_s1(**kw: Any) -> dict[str, Any]:
            if Path(kw["run_dir"]).name == "y0_run":
                y0_formal_leases_snapshots.append(read_json(h_p.case_dir / "node_leases.json"))
            return orig_formal_s1(**kw)

        h_p.set_task_handler("s1_architect", _custom_arch)
        hk_p.backend_runner = _spy_runner
        hk_p.formal_exec_fn = _spy_formal_s1
        with pytest.raises(RuntimeError):
            asyncio.run(
                daemon.run_s1_prepare(
                    h_p.case_dir,
                    init_p["case_spec"],
                    init_p["loop_state"],
                    repo_root=h_p.repo_root,
                    seal_root=h_p.seal_root,
                    hooks=hk_p,
                )
            )
        assert arch_attempts == 1 and e2e_attempts == 1
        assert any(
            s.get("task_id") == "s1_e2e_y0" and s.get("status") == "RUNNING"
            for s in in_flight_snapshots[0]["sessions"]
        )
        # S1 node_leases ownership: s1_profiler holds leased nodes during recon, then hands off to s1_e2e_y0
        assert profiler_leases_snapshots and profiler_leases_snapshots[0]
        assert all(
            v.get("status") == "LEASED" and v.get("task_id") == "s1_profiler"
            for v in profiler_leases_snapshots[0].values()
        )
        assert y0_formal_leases_snapshots and y0_formal_leases_snapshots[0]
        assert all(
            v.get("status") == "LEASED" and v.get("task_id") == "s1_e2e_y0"
            for v in y0_formal_leases_snapshots[0].values()
        )

        # Re-enter S1: completed s1_profiler, s1_sizing & s1_e2e_y0 MUST BE SKIPPED, failed s1_architect MUST RE-RUN!
        ls_re = read_json(h_p.case_dir / "loop_state.json")
        out_re = asyncio.run(
            daemon.run_s1_prepare(
                h_p.case_dir,
                init_p["case_spec"],
                ls_re,
                repo_root=h_p.repo_root,
                seal_root=h_p.seal_root,
                hooks=hk_p,
            )
        )
        assert out_re.y0_status == C.Y0_READY
        assert arch_attempts == 2
        assert e2e_attempts == 1  # NOT re-dispatched!
        # T16: S1 Sizing delivers workload_replay.json offline without requiring sizing_model_state.json
        assert (h_p.case_dir / "workload_replay.json").is_file()
        assert not (h_p.case_dir / "sizing_model_state.json").exists()
        s1_sz_calls = [r for r in h_p.invocations if r.task_id == "s1_sizing"]
        assert len(s1_sz_calls) == 1
        s1_sz_prompt = (h_p.case_dir / "dispatches" / "s1_sizing_prompt.md").read_text("utf-8")
        assert "workload_replay.json" in s1_sz_prompt
        assert "y0_record.json" not in s1_sz_prompt
        final_sessions = read_json(h_p.case_dir / "agent_sessions.json")
        arch_s = [s for s in final_sessions if s.get("task_id") == "s1_architect"][-1]
        assert arch_s["status"] == "COMPLETED" and arch_s["context_tokens"] == 54321
        assert read_json(h_p.case_dir / "node_leases.json") == {}
        bd_live = board_srv.compute_board_state(h_p.case_dir)
        assert bd_live["s1_architecture"]["exists"] is True
        assert len(bd_live["history_points"]) == 1

        # 5. S4 commit conflict preserves s4_run without re-running formal_exec_fn!
        s2_out = asyncio.run(
            daemon.run_s2_wave(
                h_p.case_dir,
                1,
                1,
                s2_mode=C.S2_MODE_DEV_OPT,
                repo_root=h_p.repo_root,
                seal_root=h_p.seal_root,
                hooks=hk_p,
            )
        )
        assert s2_out.approved_task_ids
        s2_sz_prompt = (h_p.case_dir / "dispatches" / "r1_a1_sizing_online_prompt.md").read_text(
            "utf-8"
        )
        assert "e2e_ledger.jsonl" in s2_sz_prompt and "y0_record.json" in s2_sz_prompt
        s3_out = asyncio.run(
            daemon.run_s3_integrate_and_select(
                h_p.case_dir,
                1,
                1,
                repo_root=h_p.repo_root,
                seal_root=h_p.seal_root,
                hooks=hk_p,
            )
        )
        # First S4 run completes measurement, then auditor fails before signing -> AWAITING_AUDIT
        s4_runs = 0
        orig_f_p = hk_p.formal_exec_fn
        assert orig_f_p is not None

        def _count_s4(**kw: Any) -> dict[str, Any]:
            nonlocal s4_runs
            s4_runs += 1
            return orig_f_p(**kw)

        hk_p.formal_exec_fn = _count_s4
        h_p.set_task_handler(
            "r1_a1_auditor",
            lambda _r: {
                "status": "FAILED",
                "exit_code": 1,
                "error": "net",
                "artifacts_ready": False,
            },
        )
        with pytest.raises(RuntimeError):
            asyncio.run(
                daemon.run_formal_bench(
                    h_p.case_dir,
                    1,
                    1,
                    s3_out.s3_bundle_dir,
                    repo_root=h_p.repo_root,
                    seal_root=h_p.seal_root,
                    hooks=hk_p,
                )
            )
        assert s4_runs == 1
        s4_meta_p = h_p.case_dir / "rounds" / "r1" / "attempt_1" / "s4_run" / "meta_and_git.json"
        orig_commit_c = read_json(s4_meta_p)["commit_c"]

        # Tamper s3_bundle handoff_manifest commit_sha -> MUST raise G15 WITHOUT re-running S4 or overwriting!
        s3_man_p = (
            h_p.case_dir / "rounds" / "r1" / "attempt_1" / "s3_bundle" / "handoff_manifest.json"
        )
        s3_man = read_json(s3_man_p)
        s3_man["commit_sha"] = "f" * 40
        SS.atomic_write_json(s3_man_p, s3_man)
        with pytest.raises(C.GateError) as exc_info:
            asyncio.run(
                daemon.run_formal_bench(
                    h_p.case_dir,
                    1,
                    1,
                    s3_out.s3_bundle_dir,
                    repo_root=h_p.repo_root,
                    seal_root=h_p.seal_root,
                    hooks=hk_p,
                )
            )
        assert exc_info.value.gate_code == C.G15_FORMAL_CONTRACT_VIOLATION
        assert s4_runs == 1
        assert read_json(s4_meta_p)["commit_c"] == orig_commit_c


@pytest.mark.parametrize(
    ("mode", "pulled_op", "activity"),
    [
        ("spec_only", "pull", "idle"),
        ("spec_only", None, "idle"),
        ("cfg_only", "pull_cfg", "idle"),
        ("spec_over_cfg", "pull", "idle"),
        ("spec_only", "pull", "busy"),
        ("cfg_only", "pull_cfg", "unknown"),
    ],
)
def test_verify_node_clean_cluster_exec_option_paths(
    tmp_path: Path, mode: str, pulled_op: str | None, activity: str
) -> None:
    """Default subprocess path runs contract log_pull before cleanup, keeps probe_only read-only,
    and preserves --config fallback and case_spec override priority."""
    real_repo = Path(__file__).resolve().parent.parent
    node_dir = tmp_path / "fake_nodes" / "fake-n0"
    node_dir.mkdir(parents=True)
    (node_dir / "engine.log").write_text(f"marker-{mode}\n", encoding="utf-8")
    if pulled_op:
        (node_dir / "dirty.flag").write_text("1\n", encoding="utf-8")
    order_log = tmp_path / "order.log"
    op_script = tmp_path / "node_op.py"
    op_script.write_text(
        f"#!{sys.executable}\n"
        "import json, sys\nfrom pathlib import Path\n"
        f"nd, order = Path({str(node_dir)!r}), Path({str(order_log)!r})\n"
        "op = sys.argv[1]\n"
        "if op in ('pull', 'pull_cfg'):\n"
        "    src = nd / 'engine.log'\n"
        "    if not src.is_file():\n        sys.exit(2)\n"
        "    (Path(sys.argv[3]) / f'{sys.argv[2]}.{op}.log').write_text(src.read_text('utf-8'), 'utf-8')\n"
        "elif op == 'cleanup':\n"
        "    for f in ('engine.log', 'dirty.flag'):\n        (nd / f).unlink(missing_ok=True)\n"
        "elif op == 'probe':\n"
        "    mem = 1024 if (nd / 'dirty.flag').exists() else 0\n"
        "    print(json.dumps([{'device_index': 0, 'mem_used_mib': mem, 'active_pids': [], 'health_ok': True}]))\n"
        "elif op in ('active', 'active_cfg'):\n"
        "    print(json.dumps({'run_active': sys.argv[2] == 'busy'}))\n"
        "order.open('a', encoding='utf-8').write(f'{op}\\n')\n"
        "if sys.argv[-1] == 'unknown': sys.exit(2)\n",
        encoding="utf-8",
    )
    cmd = f"{shlex.quote(sys.executable)} {shlex.quote(str(op_script))}"
    cfg_p = tmp_path / "cluster_exec.json"
    _write_json(
        cfg_p,
        {
            "log_pull_cmd_template": f"{cmd} pull_cfg {{run_tag}} {{log_dir}}",
            "cleanup_cmd_template": f"{cmd} cleanup",
            "device_probe_cmd": f"{cmd} probe",
            "active_probe_cmd": f"{cmd} active_cfg {activity}",
        },
    )
    if mode == "spec_only":
        cluster = {
            "log_pull_cmd_template": f"{cmd} pull {{run_tag}} {{log_dir}}",
            "cleanup_cmd_template": f"{cmd} cleanup",
            "device_idle_probe_cmd": f"{cmd} probe",
        }
    elif mode == "cfg_only":
        cluster = {"exec_config_path": str(cfg_p)}
    else:
        cluster = {
            "exec_config_path": str(cfg_p),
            "log_pull_cmd_template": f"{cmd} pull {{run_tag}} {{log_dir}}",
        }
    if mode != "cfg_only":
        cluster["active_probe_cmd"] = f"{cmd} active {activity}"
    spec = {**build_case_spec(case_id="c_lp", node_count=1, devices_per_node=1), "cluster": cluster}
    elog = tmp_path / "elog"
    quarantined: set[str] = set()
    rcpt = asyncio.run(
        WS.verify_node_clean_or_quarantine(
            ["fake-n0"],
            case_id="c_lp",
            run_tag="rt",
            engine_log_dir=elog,
            quarantined_nodes=quarantined,
            spec=spec,
            repo_root=real_repo,
            action="cleanup_and_probe" if pulled_op else "probe_only",
        )
    )
    if activity == "idle":
        assert rcpt.clean_nodes == ["fake-n0"] and not rcpt.newly_quarantined and not quarantined
        assert rcpt.gate_code is None
    else:
        assert not rcpt.clean_nodes and quarantined == {"fake-n0"}
        assert rcpt.gate_code == C.G12_POSTRUN_DEVICE_NOT_IDLE
    expected_order = [pulled_op, "cleanup"] if pulled_op else []
    expected_order += ["probe", "active_cfg" if mode == "cfg_only" else "active"]
    assert order_log.read_text("utf-8").splitlines() == expected_order
    if pulled_op is not None:
        assert rcpt.logs_pulled is True
        assert (elog / f"rt.{pulled_op}.log").read_text("utf-8") == f"marker-{mode}\n"
        assert not (node_dir / "engine.log").exists() and not (node_dir / "dirty.flag").exists()
    else:
        assert (node_dir / "engine.log").read_text("utf-8") == f"marker-{mode}\n"
        assert not list(elog.glob("*.log"))


def test_default_devin_backend_auto_falls_back_when_resumed_session_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When `-r <session_id>` fails with `No session found matching`, retry cleanly without `-r`."""
    cdir = tmp_path / "case_missing_resume"
    (cdir / "dispatches").mkdir(parents=True)
    env_p = cdir / "dispatches" / "r5_a1_architect_plan_prompt.md"
    env_p.write_text("# prompt\n", encoding="utf-8")
    fake_cli = tmp_path / "fake_devin"
    fake_cli.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys\n"
        "if '-r' in sys.argv:\n"
        "    sys.stderr.write(\"Error: No session found matching 'stale-session'\\n\")\n"
        "    sys.exit(1)\n"
        "print(json.dumps({'session_id': 'fresh-session', 'artifacts_ready': True, 'tool_calls_count': 2}))\n",
        encoding="utf-8",
    )
    fake_cli.chmod(0o755)
    monkeypatch.setenv("RSI_AGENT_CLI", str(fake_cli))
    monkeypatch.setenv("RSI_PERMISSION_MODE", "dangerous")
    from rsi import agent_runner as AR

    req = {
        "case_id": cdir.name,
        "case_dir": cdir,
        "repo_root": Path(__file__).resolve().parent.parent,
        "role": C.ROLE_ARCHITECT,
        "tier": "heavy",
        "task_id": "r5_a1_architect_plan",
        "envelope_path": env_p,
        "resume_id": "stale-session",
        "env": AR.build_agent_env(
            case_id=cdir.name, role=C.ROLE_ARCHITECT, tier="heavy", task_id="r5_a1_architect_plan"
        ),
        "output_paths": [],
    }
    res = asyncio.run(AR._default_devin_backend(req))
    assert res.status == "COMPLETED" and res.exit_code == 0
    assert res.session_id == "fresh-session"
