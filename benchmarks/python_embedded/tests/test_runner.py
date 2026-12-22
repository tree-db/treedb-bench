"""Integration and unit tests for benchmarks/python_embedded/runner.py and report.py."""

from __future__ import annotations

import copy
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

BENCH_DIR = Path(__file__).resolve().parent.parent
if str(BENCH_DIR) not in sys.path:
    sys.path.insert(0, str(BENCH_DIR))

import report as report_mod  # noqa: E402
import runner as runner_mod  # noqa: E402

RUNNER_SCRIPT = BENCH_DIR / "runner.py"
REPORT_SCRIPT = BENCH_DIR / "report.py"


def _run_isolated(script: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-E", "-s", str(script), *args],
        capture_output=True,
        text=True,
        check=False,
    )


def test_runner_synthetic_isolation_schema_parity_and_report(tmp_path: Path) -> None:
    out_dir = tmp_path / "run_out"
    proc = _run_isolated(
        RUNNER_SCRIPT,
        "--tier",
        "synthetic",
        "--engines",
        "duckdb,polars,sqlite",
        "--stages",
        "1,2,3a,3b,4b",
        "--queries",
        "spotlight",
        "--tries",
        "2",
        "--oltp-lookups",
        "20",
        "--oltp-inserts",
        "20",
        "--drop-caches",
        "off",
        "--allow-dirty",
        "--out",
        str(out_dir),
    )
    assert proc.returncode == 0, f"runner failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"

    summary_path = out_dir / "summary.json"
    assert summary_path.exists()
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["tier"] == "synthetic"
    assert summary["parity_ok"] is True
    assert summary["hardware"]["cpu_count"] >= 1
    assert summary["hardware"]["total_memory_bytes"] >= 1
    assert "treedb_bench" in summary["git_shas"]

    results_dir = out_dir / "results"
    result_files = sorted(results_dir.glob("*.json"))
    # 3 engines x 5 stages = 15 isolated worker runs.
    assert len(result_files) == 15

    worker_pids: list[int] = []
    stage_3a_results: list[dict] = []
    for path in result_files:
        payload = json.loads(path.read_text(encoding="utf-8"))
        runner_mod.validate_result_dict(payload)
        pid = payload["metadata"]["worker_pid"]
        assert isinstance(pid, int) and pid > 0
        assert pid != os.getpid()
        assert payload["metadata"]["isolated"] is True
        worker_pids.append(pid)
        if payload["stage"] == "stage_3a_queries":
            stage_3a_results.append(payload)

    # Every (engine, stage) must have executed in a distinct child process.
    assert len(set(worker_pids)) == len(worker_pids) == 15
    assert len(stage_3a_results) == 3

    # Verify parity passes cleanly on the real results.
    runner_mod.verify_parity(stage_3a_results, reference_engine="duckdb")

    # Inject a corrupted query digest into a copy and assert parity fails loudly.
    bad_results = copy.deepcopy(stage_3a_results)
    injected = False
    for res in bad_results:
        if res["engine"] != "duckdb":
            for q in res.get("queries", []):
                if (
                    q["status"] == "ok"
                    and not q.get("offset_tie_sensitive")
                    and q["id"] not in runner_mod.LIMIT_TIE_SENSITIVE_QUERY_IDS
                ):
                    q["result_sha256"] = "0" * 64
                    injected = True
                    break
        if injected:
            break
    assert injected, "Expected at least one deterministic ok query on non-duckdb engine"
    with pytest.raises(runner_mod.ParityError, match="Parity mismatch"):
        runner_mod.verify_parity(bad_results, reference_engine="duckdb")

    # Run report.py and verify report.md + site_payload.json.
    rep_proc = _run_isolated(
        REPORT_SCRIPT,
        "--input",
        str(out_dir),
        "--out",
        str(out_dir),
    )
    assert rep_proc.returncode == 0, f"report failed:\nSTDOUT:\n{rep_proc.stdout}\nSTDERR:\n{rep_proc.stderr}"

    report_md = (out_dir / "report.md").read_text(encoding="utf-8")
    for stage_heading in (
        "Stage 1",
        "Stage 2",
        "Stage 3A",
        "Stage 3B",
        "Stage 4A",
        "Stage 4B",
        "Stage 4C",
    ):
        assert stage_heading in report_md
    assert "Durability labels:" in report_md
    assert "TSV vs Parquet" in report_md
    assert "writable_v1" in report_md
    assert "## Reproduction Commands" in report_md

    site_payload = json.loads((out_dir / "site_payload.json").read_text(encoding="utf-8"))
    runner_mod.validate_site_payload(site_payload)
    assert site_payload["schema_version"] == "treedb_python_embedded_site_payload/v1"
    assert site_payload["tier"] == "synthetic"
    assert set(site_payload["stages"].keys()) == {"1", "2", "3A", "3B", "4A", "4B", "4C"}


def test_runner_rejects_non_isolated_invocation(tmp_path: Path) -> None:
    proc = subprocess.run(
        [
            sys.executable,
            str(RUNNER_SCRIPT),
            "--tier",
            "synthetic",
            "--engines",
            "duckdb",
            "--stages",
            "1",
            "--out",
            str(tmp_path / "out"),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 2
    assert "-E -s" in proc.stderr


def test_runner_memory_limit_skips_when_systemd_unavailable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        runner_mod,
        "check_systemd_memory_limit_support",
        lambda _gb: (False, "systemd-run cgroup v2 delegation unavailable (test)"),
    )
    out_dir = tmp_path / "mem_out"
    rc = runner_mod.main(
        [
            "--tier",
            "synthetic",
            "--engines",
            "duckdb",
            "--stages",
            "1",
            "--memory-limit-gb",
            "4",
            "--allow-dirty",
            "--allow-non-isolated",
            "--out",
            str(out_dir),
        ]
    )
    assert rc == 0
    res_files = list((out_dir / "results").glob("*.json"))
    assert len(res_files) == 1
    payload = json.loads(res_files[0].read_text(encoding="utf-8"))
    runner_mod.validate_result_dict(payload)
    assert payload["status"] == "skipped_unsupported"
    assert payload["memory_limit_bytes"] == 4 << 30
    assert "systemd" in (payload["error"] or "").lower()
    assert payload["metadata"]["retained_evidence_eligible"] is False


def test_report_module_generates_valid_payload(tmp_path: Path) -> None:
    out_dir = tmp_path / "minimal"
    results_dir = out_dir / "results"
    results_dir.mkdir(parents=True)
    sample = {
        "schema_version": "treedb_python_embedded_result/v1",
        "tier": "synthetic",
        "engine": "duckdb",
        "engine_version": "1.0.0",
        "stage": "stage_1_load",
        "durability_mode": "strict_durable",
        "cache_state": "warm",
        "git_shas": {"treedb_bench": "abcdef1"},
        "hardware": {
            "os": "linux",
            "arch": "x86_64",
            "cpu_count": 4,
            "total_memory_bytes": 1024 * 1024 * 1024,
        },
        "timings": {"load_seconds": 0.1},
        "disk_wal_excluded_bytes": 100,
        "disk_total_bytes": 120,
        "input_parquet_bytes": 500,
        "peak_rss_bytes": 1024,
        "swap_in_delta": 0,
        "swap_out_delta": 0,
        "memory_limit_bytes": None,
        "reopen_mode": "warm_reopen",
        "status": "ok",
        "error": None,
        "parity_sha256": None,
    }
    (results_dir / "duckdb__stage_1_load.json").write_text(json.dumps(sample), encoding="utf-8")
    report_path, payload_path = report_mod.generate_reports(out_dir, out_dir)
    assert report_path.exists()
    assert payload_path.exists()
    payload = json.loads(payload_path.read_text(encoding="utf-8"))
    runner_mod.validate_site_payload(payload)
