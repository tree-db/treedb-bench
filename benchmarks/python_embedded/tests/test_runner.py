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
    # sqlite skips unsupported spotlight queries (e.g. Q28 regex), so coverage is partial.
    assert summary["parity_status"] == "partial"
    assert summary["parity_ok"] is None
    assert summary["compared_queries"] > 0
    assert summary["missing_coverage"]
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
                    res.get("metadata", {}).get("parity_rows_by_id", {}).pop(q["id"], None)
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


@pytest.mark.parametrize("is_dirty", [True, False])
def test_runner_memory_limit_skips_when_systemd_unavailable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    is_dirty: bool,
) -> None:
    monkeypatch.setattr(
        runner_mod,
        "collect_git_info",
        lambda *_a, **_kw: ({"treedb_bench": "a" * 40}, is_dirty),
    )
    monkeypatch.setattr(
        runner_mod,
        "check_systemd_memory_limit_support",
        lambda _gb: (False, "systemd-run cgroup v2 delegation unavailable (test)"),
    )
    out_dir = tmp_path / f"mem_out_{is_dirty}"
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
    assert payload["metadata"]["retained_evidence_eligible"] is (not is_dirty)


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
    report_md = report_path.read_text(encoding="utf-8")
    assert "Example only" in report_md
    assert "not_checked" in report_md


def test_runner_stale_result_unlinked_and_nonzero_worker_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    out_dir = tmp_path / "stale_out"
    results_dir = out_dir / "results"
    results_dir.mkdir(parents=True)
    stale_ok = {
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
            "total_memory_bytes": 1024,
        },
        "timings": {"load_seconds": 0.1},
        "disk_wal_excluded_bytes": 10,
        "disk_total_bytes": 10,
        "input_parquet_bytes": 10,
        "peak_rss_bytes": 10,
        "swap_in_delta": 0,
        "swap_out_delta": 0,
        "memory_limit_bytes": None,
        "reopen_mode": "warm_reopen",
        "status": "ok",
        "error": None,
        "parity_sha256": None,
    }
    (results_dir / "duckdb__stage_1_load.json").write_text(json.dumps(stale_ok), encoding="utf-8")
    (results_dir / "unselected__stage_2_compact.json").write_text(json.dumps(stale_ok), encoding="utf-8")

    monkeypatch.setattr(
        runner_mod,
        "collect_git_info",
        lambda *_a, **_kw: ({"treedb_bench": "a" * 40}, False),
    )

    def _crash_worker(*_args, **_kwargs):
        return subprocess.CompletedProcess(args=[], returncode=1, stdout="", stderr="boom")

    monkeypatch.setattr(runner_mod.subprocess, "run", _crash_worker)

    rc = runner_mod.main(
        [
            "--tier",
            "synthetic",
            "--engines",
            "duckdb",
            "--stages",
            "1",
            "--allow-non-isolated",
            "--out",
            str(out_dir),
        ]
    )
    assert rc == 1
    summary = json.loads((out_dir / "summary.json").read_text(encoding="utf-8"))
    assert summary["result_files"] == ["duckdb__stage_1_load.json"]
    assert summary["retained_evidence_eligible"] is False
    payload = json.loads((results_dir / "duckdb__stage_1_load.json").read_text(encoding="utf-8"))
    assert payload["status"] == "error"
    assert "boom" in (payload["error"] or "")

    # report.py must load ONLY summary.json's result_files (ignoring stale unselected file).
    _summary, loaded = report_mod.load_run_artifacts(out_dir)
    assert len(loaded) == 1
    assert loaded[0]["engine"] == "duckdb"


def test_input_manifest_blocks_mismatched_reopen_and_synthetic_rows_keyed(tmp_path: Path) -> None:
    pq_50 = runner_mod._ensure_dataset_parquet(
        "synthetic",
        data_dir=tmp_path / "data",
        explicit_parquet=None,
        out_dir=tmp_path / "out",
        synthetic_rows=50,
    )
    pq_75 = runner_mod._ensure_dataset_parquet(
        "synthetic",
        data_dir=tmp_path / "data",
        explicit_parquet=None,
        out_dir=tmp_path / "out",
        synthetic_rows=75,
    )
    assert pq_50 != pq_75
    assert pq_50.exists() and pq_75.exists()

    work_dir = tmp_path / "work"
    work_dir.mkdir()
    (work_dir / "hits.duckdb").write_text("dummy", encoding="utf-8")
    sig_50 = runner_mod._input_signature(pq_50, "synthetic", 50)
    sig_75 = runner_mod._input_signature(pq_75, "synthetic", 75)
    runner_mod._write_input_manifest(work_dir, sig_50, stage_2_compacted=False)
    runner_mod._verify_input_manifest(work_dir, sig_50)
    with pytest.raises(RuntimeError, match="different input"):
        runner_mod._verify_input_manifest(work_dir, sig_75)


def test_evaluate_parity_not_checked_without_reference() -> None:
    ev_empty = runner_mod.evaluate_parity([], reference_engine="duckdb")
    assert ev_empty["parity_status"] == "not_checked"
    assert ev_empty["parity_ok"] is None
    assert ev_empty["compared_queries"] == 0

    only_sqlite = [
        {
            "engine": "sqlite",
            "queries": [{"id": "Q00", "status": "ok", "row_count": 1, "result_sha256": "a" * 64}],
        }
    ]
    ev_no_ref = runner_mod.evaluate_parity(only_sqlite, reference_engine="duckdb")
    assert ev_no_ref["parity_status"] == "not_checked"
    assert ev_no_ref["parity_ok"] is None
    assert ev_no_ref["missing_coverage"]


def test_cold_drop_with_repeated_queries_labels_warm(monkeypatch: pytest.MonkeyPatch) -> None:
    class _FakeAdapter:
        def run_query(self, _qid: str, _sql: str):
            return [(1,)], ["c"]

    q_out, _by_id, _total, status, err, eff_state, caveats = runner_mod._execute_query_loop(
        _FakeAdapter(),  # type: ignore[arg-type]
        qids=["Q00", "Q01"],
        tries=2,
        initial_cache_state="cold",
        cold_drop_performed=True,
    )
    assert status == "ok" and err is None
    assert eff_state == "warm"
    assert all(q.cache_state == "warm" for q in q_out)
    assert any("cold_drop_performed=true" in c for c in caveats)


def test_stage_4c_default_spotlight_and_prereq_and_memory_budget(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import go_control.run_control as gc_mod

    pq_path = runner_mod._ensure_dataset_parquet(
        "synthetic",
        data_dir=tmp_path / "data",
        explicit_parquet=None,
        out_dir=tmp_path / "out",
        synthetic_rows=20,
    )
    sig = runner_mod._input_signature(pq_path, "synthetic", 20)
    work_dir = tmp_path / "work" / "treedb"
    work_dir.mkdir(parents=True)
    (work_dir / "index.db").write_text("x", encoding="utf-8")

    # Reject non-TreeDB engine.
    ok, reason = runner_mod._check_stage_4c_prerequisite("duckdb", work_dir, sig)
    assert not ok and "TreeDB" in (reason or "")

    # Reject uncompacted TreeDB dir.
    runner_mod._write_input_manifest(work_dir, sig, stage_2_compacted=False)
    ok, reason = runner_mod._check_stage_4c_prerequisite("treedb", work_dir, sig)
    assert not ok and "Stage 2" in (reason or "")

    # Accept compacted TreeDB dir.
    runner_mod._write_input_manifest(work_dir, sig, stage_2_compacted=True)
    ok, reason = runner_mod._check_stage_4c_prerequisite("treedb", work_dir, sig)
    assert ok and reason is None

    captured: dict = {}

    def _fake_run_go_control(*_args, **kwargs):
        captured.update(kwargs)
        return {
            "schema_version": "treedb_python_embedded_result/v1",
            "tier": "synthetic",
            "engine": "treedb_go_control",
            "engine_version": "test",
            "stage": "stage_4c_go_control",
            "durability_mode": "strict_durable",
            "cache_state": kwargs["cache_state"],
            "git_shas": kwargs["git_shas"],
            "hardware": kwargs["hardware"],
            "timings": {"query_total_seconds": 0.1, "query_seconds_by_id": {"Q00": 0.1}},
            "disk_wal_excluded_bytes": 1,
            "disk_total_bytes": 1,
            "input_parquet_bytes": kwargs["input_parquet_bytes"],
            "peak_rss_bytes": None,
            "swap_in_delta": None,
            "swap_out_delta": None,
            "memory_limit_bytes": 8 << 30,
            "reopen_mode": "warm_reopen",
            "status": "ok",
            "error": None,
            "parity_sha256": None,
            "metadata": {},
            "caveats": [],
        }

    monkeypatch.setattr(gc_mod, "run_go_control", _fake_run_go_control)
    monkeypatch.setattr(runner_mod, "collect_git_info", lambda *_a, **_kw: ({"treedb_bench": "a" * 40}, False))
    res_path = tmp_path / "out" / "results" / "treedb__stage_4c_go_control.json"
    args = runner_mod.build_parser().parse_args(
        [
            "--worker",
            "--tier",
            "synthetic",
            "--engine",
            "treedb",
            "--stage",
            "stage_4c_go_control",
            "--parquet",
            str(pq_path),
            "--work-dir",
            str(work_dir),
            "--result-path",
            str(res_path),
            "--synthetic-rows",
            "20",
            "--memory-limit-gb",
            "4",
            "--drop-caches",
            "off",
            "--go-control-binary",
            "/bin/echo",
        ]
    )
    rc = runner_mod._run_worker(args)
    assert rc == 0
    expected_go_q = ",".join(str(int(q[1:])) for q in runner_mod.SPOTLIGHT_QUERY_IDS)
    assert captured["queries"] == expected_go_q
    payload = json.loads(res_path.read_text(encoding="utf-8"))
    runner_mod.validate_result_dict(payload)
    assert payload["memory_limit_bytes"] == 4 << 30
    assert payload["metadata"]["go_sql_max_memory_bytes"] == 8 << 30


def test_stage_4a_executes_secondary_duckdb_mode(tmp_path: Path) -> None:
    out_dir = tmp_path / "s4a_out"
    proc = _run_isolated(
        RUNNER_SCRIPT,
        "--tier",
        "synthetic",
        "--engines",
        "duckdb:compacted_zstd_sorted",
        "--stages",
        "4a",
        "--queries",
        "Q00,Q01",
        "--tries",
        "1",
        "--synthetic-rows",
        "50",
        "--drop-caches",
        "off",
        "--allow-dirty",
        "--out",
        str(out_dir),
    )
    assert proc.returncode == 0, f"stderr: {proc.stderr}"
    res_path = out_dir / "results" / "duckdb_compacted_zstd_sorted__stage_4a_secondary.json"
    payload = json.loads(res_path.read_text(encoding="utf-8"))
    runner_mod.validate_result_dict(payload)
    assert payload["status"] == "ok"
    assert payload["metadata"]["stage_4a_mode"] == "duckdb:compacted_zstd_sorted"
    assert len(payload["queries"]) == 2


def test_polars_sorted_zstd_streaming_alias_and_recompact_after_stage2(tmp_path: Path) -> None:
    assert runner_mod._adapter_info_for_spec("polars:sorted_zstd_streaming") == (
        "strict_durable",
        "warm_reopen",
    )
    out_dir = tmp_path / "polars_recompact"
    proc = _run_isolated(
        RUNNER_SCRIPT,
        "--tier",
        "synthetic",
        "--engines",
        "polars:sorted_zstd_streaming",
        "--stages",
        "1,2,4a",
        "--queries",
        "Q00",
        "--tries",
        "1",
        "--synthetic-rows",
        "30",
        "--drop-caches",
        "off",
        "--allow-dirty",
        "--out",
        str(out_dir),
    )
    assert proc.returncode == 0, f"stderr: {proc.stderr}"
    s4a = json.loads(
        (out_dir / "results" / "polars_sorted_zstd_streaming__stage_4a_secondary.json").read_text(
            encoding="utf-8"
        )
    )
    assert s4a["status"] == "ok"
    assert s4a["durability_mode"] == "strict_durable"
    assert s4a["reopen_mode"] == "warm_reopen"
    assert s4a["queries"][0]["row_count"] == 1

    # Stage 1 reload with a different row count in the same out dir invalidates old sorted artifact.
    pq_new = runner_mod._ensure_dataset_parquet(
        "synthetic",
        data_dir=tmp_path / "data_new",
        explicit_parquet=None,
        out_dir=out_dir,
        synthetic_rows=45,
    )
    work_dir = out_dir / "work" / "polars_sorted_zstd_streaming"
    assert (work_dir / "hits_sorted_zstd.parquet").exists()
    adapter = runner_mod.build_adapter("polars:sorted_zstd_streaming")
    adapter.load(pq_new, work_dir)
    assert not (work_dir / "hits_sorted_zstd.parquet").exists()


def test_input_manifest_rejects_equal_size_replaced_file(tmp_path: Path) -> None:
    pq = tmp_path / "hits.parquet"
    pq.write_bytes(b"ABCD1234")
    sig1 = runner_mod._input_signature(pq, "cb-100k", 0)
    work_dir = tmp_path / "work"
    work_dir.mkdir()
    (work_dir / "index.db").write_text("x", encoding="utf-8")
    runner_mod._write_input_manifest(work_dir, sig1, stage_2_compacted=True)

    # Replace in place with identical byte length, different bytes.
    pq.write_bytes(b"WXYZ5678")
    sig2 = runner_mod._input_signature(pq, "cb-100k", 0)
    assert sig1["input_parquet_bytes"] == sig2["input_parquet_bytes"]
    assert sig1["input_parquet_sha256"] != sig2["input_parquet_sha256"]

    with pytest.raises(RuntimeError, match="input_parquet_sha256"):
        runner_mod._verify_input_manifest(work_dir, sig2)
    ok, reason = runner_mod._check_stage_4c_prerequisite("treedb", work_dir, sig2)
    assert not ok and "input_parquet_sha256" in (reason or "")


def test_stage2_clears_marker_before_failed_recompact(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pq = tmp_path / "hits.parquet"
    pq.write_bytes(b"PARQTEST")
    sig = runner_mod._input_signature(pq, "synthetic", 10)
    work_dir = tmp_path / "work" / "treedb"
    work_dir.mkdir(parents=True)
    (work_dir / "index.db").write_text("db", encoding="utf-8")
    runner_mod._write_input_manifest(work_dir, sig, stage_2_compacted=True, treedb_profile="command_wal_durable")

    class _FailingCompactAdapter:
        def engine_version(self) -> str:
            return "test"

        def reopen(self, _work_dir: Path) -> float:
            return 0.01

        def compact(self) -> float:
            raise RuntimeError("compact exploded")

        def close(self) -> None:
            pass

    monkeypatch.setattr(runner_mod, "build_adapter", lambda *_a, **_kw: _FailingCompactAdapter())
    monkeypatch.setattr(runner_mod, "collect_git_info", lambda *_a, **_kw: ({"treedb_bench": "a" * 40}, False))
    res_path = tmp_path / "out" / "results" / "treedb__stage_2_compact.json"
    args = runner_mod.build_parser().parse_args(
        [
            "--worker",
            "--tier",
            "synthetic",
            "--engine",
            "treedb",
            "--stage",
            "stage_2_compact",
            "--parquet",
            str(pq),
            "--work-dir",
            str(work_dir),
            "--result-path",
            str(res_path),
            "--synthetic-rows",
            "10",
            "--drop-caches",
            "off",
        ]
    )
    rc = runner_mod._run_worker(args)
    assert rc == 1
    ok, reason = runner_mod._check_stage_4c_prerequisite("treedb", work_dir, sig)
    assert not ok and "Stage 2" in (reason or "")


def test_stage_4c_uses_stage2_profile_and_skips_fast(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pq = tmp_path / "hits.parquet"
    pq.write_bytes(b"PARQFAST")
    sig = runner_mod._input_signature(pq, "synthetic", 10)
    work_dir = tmp_path / "work" / "treedb_no_wal_fast"
    work_dir.mkdir(parents=True)
    (work_dir / "index.db").write_text("db", encoding="utf-8")
    runner_mod._write_input_manifest(work_dir, sig, stage_2_compacted=True, treedb_profile="no_wal_fast")
    monkeypatch.setattr(runner_mod, "collect_git_info", lambda *_a, **_kw: ({"treedb_bench": "a" * 40}, False))
    res_path = tmp_path / "out" / "results" / "treedb_no_wal_fast__stage_4c_go_control.json"
    args = runner_mod.build_parser().parse_args(
        [
            "--worker",
            "--tier",
            "synthetic",
            "--engine",
            "treedb:no_wal_fast",
            "--stage",
            "stage_4c_go_control",
            "--parquet",
            str(pq),
            "--work-dir",
            str(work_dir),
            "--result-path",
            str(res_path),
            "--synthetic-rows",
            "10",
            "--drop-caches",
            "off",
            "--go-control-binary",
            "/bin/echo",
        ]
    )
    rc = runner_mod._run_worker(args)
    assert rc == 0
    payload = json.loads(res_path.read_text(encoding="utf-8"))
    runner_mod.validate_result_dict(payload)
    assert payload["status"] == "skipped_unsupported"
    assert "no_wal_fast" in (payload["error"] or "")
    assert payload["metadata"]["source_engine"] == "treedb:no_wal_fast"


def test_worker_skips_cleanly_when_adapter_version_raises_importerror(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pq = tmp_path / "hits.parquet"
    pq.write_bytes(b"PARQ")

    class _MissingWheelAdapter:
        def engine_version(self) -> str:
            raise ImportError("treedb-embedded wheel not installed")

        def close(self) -> None:
            pass

    monkeypatch.setattr(runner_mod, "build_adapter", lambda *_a, **_kw: _MissingWheelAdapter())
    monkeypatch.setattr(runner_mod, "collect_git_info", lambda *_a, **_kw: ({"treedb_bench": "a" * 40}, False))
    res_path = tmp_path / "out" / "results" / "treedb__stage_1_load.json"
    args = runner_mod.build_parser().parse_args(
        [
            "--worker",
            "--tier",
            "synthetic",
            "--engine",
            "treedb",
            "--stage",
            "stage_1_load",
            "--parquet",
            str(pq),
            "--work-dir",
            str(tmp_path / "work"),
            "--result-path",
            str(res_path),
            "--drop-caches",
            "off",
        ]
    )
    rc = runner_mod._run_worker(args)
    assert rc == 0
    payload = json.loads(res_path.read_text(encoding="utf-8"))
    runner_mod.validate_result_dict(payload)
    assert payload["status"] == "skipped_unsupported"
    assert "wheel" in (payload["error"] or "").lower()


def test_post_load_query_after_cold_drop_labeled_warm(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pq = tmp_path / "hits.parquet"
    pq.write_bytes(b"PARQ")

    class _SimpleAdapter:
        def engine_version(self) -> str:
            return "1.0"

        def load(self, *_a, **_kw) -> float:
            return 0.01

        def run_query(self, _qid: str, _sql: str):
            return [(1,)], ["c"]

        def close(self) -> None:
            pass

    monkeypatch.setattr(runner_mod, "build_adapter", lambda *_a, **_kw: _SimpleAdapter())
    monkeypatch.setattr(runner_mod, "collect_git_info", lambda *_a, **_kw: ({"treedb_bench": "a" * 40}, False))
    monkeypatch.setattr(runner_mod, "_resolve_cache_state", lambda _mode: ("cold", None))
    res_path = tmp_path / "out" / "results" / "duckdb__stage_3a_queries.json"
    args = runner_mod.build_parser().parse_args(
        [
            "--worker",
            "--tier",
            "synthetic",
            "--engine",
            "duckdb",
            "--stage",
            "stage_3a_queries",
            "--parquet",
            str(pq),
            "--work-dir",
            str(tmp_path / "work_fresh"),
            "--result-path",
            str(res_path),
            "--queries",
            "Q00",
            "--tries",
            "1",
            "--drop-caches",
            "auto",
        ]
    )
    rc = runner_mod._run_worker(args)
    assert rc == 0
    payload = json.loads(res_path.read_text(encoding="utf-8"))
    assert payload["cache_state"] == "warm"
    assert payload["queries"][0]["cache_state"] == "warm"
    assert payload["metadata"]["cold_drop_performed"] is True


def test_evaluate_parity_reports_partial_coverage() -> None:
    results = [
        {
            "engine": "duckdb",
            "queries": [
                {"id": "Q00", "status": "ok", "row_count": 1, "result_sha256": "a" * 64},
                {"id": "Q01", "status": "ok", "row_count": 1, "result_sha256": "b" * 64},
            ],
        },
        {
            "engine": "polars",
            "queries": [
                {"id": "Q00", "status": "ok", "row_count": 1, "result_sha256": "a" * 64},
                {"id": "Q01", "status": "skipped_unsupported", "row_count": None, "result_sha256": None},
            ],
        },
    ]
    ev = runner_mod.evaluate_parity(results, reference_engine="duckdb")
    assert ev["parity_status"] == "partial"
    assert ev["parity_ok"] is None
    assert ev["compared_queries"] == 1
    assert any("Q01" in m for m in ev["missing_coverage"])


def test_collect_git_info_excludes_pycache_and_out_dir(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init"], cwd=str(repo), check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "t@example.com"], cwd=str(repo), check=True)
    subprocess.run(["git", "config", "user.name", "Test"], cwd=str(repo), check=True)
    (repo / "src.py").write_text("x = 1\n", encoding="utf-8")
    subprocess.run(["git", "add", "src.py"], cwd=str(repo), check=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=str(repo), check=True, capture_output=True)

    (repo / "__pycache__").mkdir()
    (repo / "__pycache__" / "src.cpython-313.pyc").write_bytes(b"pyc")
    (repo / "out_pybench").mkdir()
    (repo / "out_pybench" / "summary.json").write_text("{}", encoding="utf-8")
    custom_out = repo / "custom_out"
    custom_out.mkdir()
    (custom_out / "x.json").write_text("{}", encoding="utf-8")

    _shas, dirty = runner_mod.collect_git_info(repo, exclude_paths=[custom_out])
    assert dirty is False

    (repo / "src.py").write_text("x = 2\n", encoding="utf-8")
    _shas, dirty_after = runner_mod.collect_git_info(repo, exclude_paths=[custom_out])
    assert dirty_after is True


def test_report_preserves_eligibility_parity_distinct_4c_and_interpreter(tmp_path: Path) -> None:
    out_dir = tmp_path / "rep_out"
    results_dir = out_dir / "results"
    results_dir.mkdir(parents=True)
    base = {
        "schema_version": "treedb_python_embedded_result/v1",
        "tier": "synthetic",
        "engine_version": "1.0.0",
        "durability_mode": "strict_durable",
        "cache_state": "warm",
        "git_shas": {"treedb_bench": "abcdef1"},
        "hardware": {"os": "linux", "arch": "x86_64", "cpu_count": 4, "total_memory_bytes": 1024},
        "timings": {},
        "disk_wal_excluded_bytes": 1,
        "disk_total_bytes": 1,
        "input_parquet_bytes": 1,
        "peak_rss_bytes": 1,
        "swap_in_delta": 0,
        "swap_out_delta": 0,
        "memory_limit_bytes": None,
        "reopen_mode": "warm_reopen",
        "status": "ok",
        "error": None,
        "parity_sha256": None,
    }
    r1 = {
        **base,
        "engine": "treedb_go_control",
        "stage": "stage_4c_go_control",
        "metadata": {"retained_evidence_eligible": True, "source_engine": "treedb"},
    }
    r2 = {
        **base,
        "engine": "treedb_go_control",
        "stage": "stage_4c_go_control",
        "metadata": {"retained_evidence_eligible": True, "source_engine": "treedb:command_wal_durable"},
    }
    (results_dir / "r1.json").write_text(json.dumps(r1), encoding="utf-8")
    (results_dir / "r2.json").write_text(json.dumps(r2), encoding="utf-8")
    summary = {
        "tier": "synthetic",
        "generated_at": "2026-12-22T00:00:00+00:00",
        "git_shas": {"treedb_bench": "abcdef1"},
        "git_dirty": False,
        "retained_evidence_eligible": False,
        "parity_status": "failed",
        "parity_ok": False,
        "parity_error": "Q00 mismatch",
        "missing_coverage": [],
        "hardware": base["hardware"],
        "result_files": ["r1.json", "r2.json"],
        "command": ["/opt/venv/bin/python", "-E", "-s", "benchmarks/python_embedded/runner.py", "--out", "./my_out"],
    }
    (out_dir / "summary.json").write_text(json.dumps(summary), encoding="utf-8")
    report_path, payload_path = report_mod.generate_reports(out_dir, out_dir)
    payload = json.loads(payload_path.read_text(encoding="utf-8"))
    runner_mod.validate_site_payload(payload)
    assert payload["retained_evidence_eligible"] is False
    assert payload["parity_status"] == "failed"
    assert payload["parity_error"] == "Q00 mismatch"
    s4c = payload["stages"]["4C"]
    assert set(s4c.keys()) == {
        "treedb_go_control:treedb",
        "treedb_go_control:treedb:command_wal_durable",
    }
    assert all(rec["metadata"]["retained_evidence_eligible"] is False for rec in s4c.values())
    report_md = report_path.read_text(encoding="utf-8")
    assert "/opt/venv/bin/python -E -s benchmarks/python_embedded/report.py" in report_md


def test_evaluate_parity_uses_float_tolerance_when_digests_differ_at_rounding_boundary() -> None:
    results = [
        {
            "engine": "duckdb",
            "queries": [
                {"id": "Q13", "status": "ok", "row_count": 1, "result_sha256": "a" * 64},
            ],
            "metadata": {
                "parity_rows_by_id": {
                    "Q13": {"columns": ["avg_val"], "rows": [[1.2345649]]},
                }
            },
        },
        {
            "engine": "polars",
            "queries": [
                {"id": "Q13", "status": "ok", "row_count": 1, "result_sha256": "b" * 64},
            ],
            "metadata": {
                "parity_rows_by_id": {
                    "Q13": {"columns": ["avg_val"], "rows": [[1.2345651]]},
                }
            },
        },
    ]
    ev = runner_mod.evaluate_parity(results, reference_engine="duckdb")
    assert ev["parity_status"] == "passed"
    assert ev["parity_ok"] is True
    assert ev["compared_queries"] == 1
    assert ev["error"] is None


def test_stage_3b_after_load_with_cold_drop_labeled_warm(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pq = tmp_path / "hits.parquet"
    pq.write_bytes(b"PARQ")

    class _SimpleExtractAdapter:
        def engine_version(self) -> str:
            return "1.0"

        def load(self, *_a, **_kw) -> float:
            return 0.01

        def run_stage_3b(self, _cols, row_limit=1000):
            return {"status": "ok", "elapsed_seconds": 0.02, "row_count": 10}

        def close(self) -> None:
            pass

    monkeypatch.setattr(runner_mod, "build_adapter", lambda *_a, **_kw: _SimpleExtractAdapter())
    monkeypatch.setattr(runner_mod, "collect_git_info", lambda *_a, **_kw: ({"treedb_bench": "a" * 40}, False))
    monkeypatch.setattr(runner_mod, "_resolve_cache_state", lambda _mode: ("cold", None))
    res_path = tmp_path / "out" / "results" / "duckdb__stage_3b_extract.json"
    args = runner_mod.build_parser().parse_args(
        [
            "--worker",
            "--tier",
            "synthetic",
            "--engine",
            "duckdb",
            "--stage",
            "stage_3b_extract",
            "--parquet",
            str(pq),
            "--work-dir",
            str(tmp_path / "work_fresh_3b"),
            "--result-path",
            str(res_path),
            "--drop-caches",
            "auto",
        ]
    )
    rc = runner_mod._run_worker(args)
    assert rc == 0
    payload = json.loads(res_path.read_text(encoding="utf-8"))
    assert payload["cache_state"] == "warm"
    assert payload["metadata"]["cold_drop_performed"] is True


def test_stage_1_resets_existing_treedb_work_dir(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pq = tmp_path / "hits.parquet"
    pq.write_bytes(b"PARQ")
    work_dir = tmp_path / "work_treedb"
    work_dir.mkdir()
    stale = work_dir / "index.db"
    stale.write_bytes(b"stale")
    seen_stale_exists: list[bool] = []

    class _FakeTreeDBLoadAdapter:
        profile = "command_wal_durable"

        def engine_version(self) -> str:
            return "v0.1.24"

        def load(self, _pq: Path, wd: Path, **_kw) -> float:
            seen_stale_exists.append((wd / "index.db").exists())
            return 0.01

        def close(self) -> None:
            pass

    monkeypatch.setattr(runner_mod, "build_adapter", lambda *_a, **_kw: _FakeTreeDBLoadAdapter())
    monkeypatch.setattr(runner_mod, "collect_git_info", lambda *_a, **_kw: ({"treedb_bench": "a" * 40}, False))
    monkeypatch.setattr(runner_mod, "_resolve_cache_state", lambda _mode: ("warm", None))
    res_path = tmp_path / "out" / "results" / "treedb__stage_1_load.json"
    args = runner_mod.build_parser().parse_args(
        [
            "--worker",
            "--tier",
            "synthetic",
            "--engine",
            "treedb",
            "--stage",
            "stage_1_load",
            "--parquet",
            str(pq),
            "--work-dir",
            str(work_dir),
            "--result-path",
            str(res_path),
            "--drop-caches",
            "off",
        ]
    )
    rc = runner_mod._run_worker(args)
    assert rc == 0
    assert seen_stale_exists == [False]


def test_evaluate_parity_rejects_raw_float_mismatch_even_when_digests_match() -> None:
    same_sha = "c" * 64
    results = [
        {
            "engine": "duckdb",
            "queries": [
                {"id": "Q01", "status": "ok", "row_count": 1, "result_sha256": same_sha},
            ],
            "metadata": {
                "parity_rows_by_id": {
                    "Q01": {"columns": ["avg_val"], "rows": [[1.234561]]},
                }
            },
        },
        {
            "engine": "polars",
            "queries": [
                {"id": "Q01", "status": "ok", "row_count": 1, "result_sha256": same_sha},
            ],
            "metadata": {
                "parity_rows_by_id": {
                    "Q01": {"columns": ["avg_val"], "rows": [[1.234564]]},
                }
            },
        },
    ]
    ev = runner_mod.evaluate_parity(results, reference_engine="duckdb")
    assert ev["parity_status"] == "failed"
    assert ev["parity_ok"] is False
    assert "raw rows differ beyond tolerance" in (ev["error"] or "")


def test_stage_4b_after_cold_drop_labeled_warm(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pq = tmp_path / "hits.parquet"
    pq.write_bytes(b"PARQ")

    class _SimpleOLTPAdapter:
        def engine_version(self) -> str:
            return "1.0"

        def load(self, *_a, **_kw) -> float:
            return 0.01

        def run_stage_4b(self, **_kw):
            return {"status": "ok", "oltp_lookup_seconds": 0.01, "oltp_insert_seconds": 0.02}

        def close(self) -> None:
            pass

    monkeypatch.setattr(runner_mod, "build_adapter", lambda *_a, **_kw: _SimpleOLTPAdapter())
    monkeypatch.setattr(runner_mod, "collect_git_info", lambda *_a, **_kw: ({"treedb_bench": "a" * 40}, False))
    monkeypatch.setattr(runner_mod, "_resolve_cache_state", lambda _mode: ("cold", None))
    res_path = tmp_path / "out" / "results" / "duckdb__stage_4b_oltp.json"
    args = runner_mod.build_parser().parse_args(
        [
            "--worker",
            "--tier",
            "synthetic",
            "--engine",
            "duckdb",
            "--stage",
            "stage_4b_oltp",
            "--parquet",
            str(pq),
            "--work-dir",
            str(tmp_path / "work_fresh_4b"),
            "--result-path",
            str(res_path),
            "--drop-caches",
            "auto",
        ]
    )
    rc = runner_mod._run_worker(args)
    assert rc == 0
    payload = json.loads(res_path.read_text(encoding="utf-8"))
    assert payload["cache_state"] == "warm"
    assert payload["metadata"]["cold_drop_performed"] is True


def test_evaluate_parity_skips_empty_duckdb_reference_for_populated_secondary() -> None:
    results = [
        {"engine": "duckdb", "status": "skipped_unsupported", "queries": []},
        {
            "engine": "duckdb:compacted_zstd_sorted",
            "queries": [
                {"id": "Q00", "status": "ok", "row_count": 1, "result_sha256": "a" * 64},
            ],
        },
        {
            "engine": "polars:sorted_zstd",
            "queries": [
                {"id": "Q00", "status": "ok", "row_count": 1, "result_sha256": "b" * 64},
            ],
        },
    ]
    ev = runner_mod.evaluate_parity(results, reference_engine="duckdb")
    assert ev["parity_status"] == "failed"
    assert ev["parity_ok"] is False
    assert ev["compared_queries"] == 1
    assert "duckdb:compacted_zstd_sorted" in (ev["error"] or "")


def test_runner_require_memory_limit_fails_closed_when_systemd_unavailable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        runner_mod,
        "collect_git_info",
        lambda *_a, **_kw: ({"treedb_bench": "a" * 40}, False),
    )
    monkeypatch.setattr(
        runner_mod,
        "check_systemd_memory_limit_support",
        lambda _gb: (False, "systemd-run cgroup v2 delegation unavailable (test)"),
    )
    out_dir = tmp_path / "mem_req_out"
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
            "--require-memory-limit",
            "--allow-dirty",
            "--allow-non-isolated",
            "--out",
            str(out_dir),
        ]
    )
    assert rc == 1
    res_files = list((out_dir / "results").glob("*.json"))
    assert len(res_files) == 1
    payload = json.loads(res_files[0].read_text(encoding="utf-8"))
    runner_mod.validate_result_dict(payload)
    assert payload["status"] == "error"
    assert payload["memory_limit_bytes"] == 4 << 30
    assert "systemd" in (payload["error"] or "").lower()


def test_polars_queries_all_executes_43_queries(tmp_path: Path) -> None:
    pytest.importorskip("polars")
    pytest.importorskip("duckdb")
    out_dir = tmp_path / "all43_out"
    proc = _run_isolated(
        RUNNER_SCRIPT,
        "--tier",
        "synthetic",
        "--engines",
        "duckdb,polars",
        "--stages",
        "1,3a",
        "--queries",
        "all",
        "--tries",
        "1",
        "--drop-caches",
        "off",
        "--allow-dirty",
        "--out",
        str(out_dir),
    )
    assert proc.returncode == 0, f"runner failed:\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    polars_3a = json.loads((out_dir / "results" / "polars__stage_3a_queries.json").read_text(encoding="utf-8"))
    assert polars_3a["status"] == "ok"
    assert len(polars_3a["queries"]) == 43
    assert all(q["status"] == "ok" for q in polars_3a["queries"]), [
        q for q in polars_3a["queries"] if q["status"] != "ok"
    ]


def test_report_surfaces_all43_q22_worst5_arrow_mode_and_mem_limit(tmp_path: Path) -> None:
    out_dir = tmp_path / "rep_a13"
    results_dir = out_dir / "results"
    results_dir.mkdir(parents=True)

    duck_qs = [
        {
            "id": f"Q{i:02d}",
            "status": "ok",
            "elapsed_seconds": 0.1,
            "row_count": 1,
            "result_sha256": "a" * 64,
            "error": None,
        }
        for i in range(43)
    ]
    treedb_qs = [
        {
            "id": f"Q{i:02d}",
            "status": "ok",
            "elapsed_seconds": 0.1 + (0.5 if i == 22 else (0.05 * (i % 7))),
            "row_count": 1,
            "result_sha256": "a" * 64,
            "error": None,
        }
        for i in range(43)
    ]
    base_hw = {
        "os": "linux",
        "arch": "x86_64",
        "cpu_count": 4,
        "total_memory_bytes": 16 << 30,
    }
    duck_3a = {
        "schema_version": "treedb_python_embedded_result/v1",
        "tier": "cb-1m",
        "engine": "duckdb",
        "engine_version": "1.0.0",
        "stage": "stage_3a_queries",
        "durability_mode": "strict_durable",
        "cache_state": "warm",
        "git_shas": {"treedb_bench": "abcdef1"},
        "hardware": base_hw,
        "timings": {"query_total_seconds": sum(q["elapsed_seconds"] for q in duck_qs)},
        "disk_wal_excluded_bytes": 100,
        "disk_total_bytes": 120,
        "input_parquet_bytes": 500,
        "peak_rss_bytes": 1 << 30,
        "swap_in_delta": 0,
        "swap_out_delta": 0,
        "memory_limit_bytes": 4 << 30,
        "reopen_mode": "warm_reopen",
        "status": "ok",
        "error": None,
        "parity_sha256": "a" * 64,
        "queries": duck_qs,
    }
    treedb_3a = {
        **duck_3a,
        "engine": "treedb",
        "engine_version": "v0.1.25",
        "reopen_mode": "read_only_v1",
        "timings": {"query_total_seconds": sum(q["elapsed_seconds"] for q in treedb_qs)},
        "swap_in_delta": 12,
        "swap_out_delta": 4,
        "status": "oom",
        "error": "oom killed",
        "queries": treedb_qs,
    }
    treedb_3b = {
        **duck_3a,
        "engine": "treedb",
        "stage": "stage_3b_extract",
        "reopen_mode": "read_only_v1",
        "timings": {"extract_seconds": 0.25},
        "queries": [],
        "metadata": {
            "stage_3b": {
                "extract_format": "arrow_c_stream",
                "schema_cast_source": "arrow_c_stream",
                "row_count": 1000000,
            }
        },
    }
    runner_mod.validate_result_dict(duck_3a)
    runner_mod.validate_result_dict(treedb_3a)
    runner_mod.validate_result_dict(treedb_3b)

    (results_dir / "duckdb__stage_3a_queries.json").write_text(json.dumps(duck_3a), encoding="utf-8")
    (results_dir / "treedb__stage_3a_queries.json").write_text(json.dumps(treedb_3a), encoding="utf-8")
    (results_dir / "treedb__stage_3b_extract.json").write_text(json.dumps(treedb_3b), encoding="utf-8")

    report_path, _payload_path = report_mod.generate_reports(out_dir, out_dir)
    md = report_path.read_text(encoding="utf-8")
    assert "all43" in md
    assert "Q22" in md
    assert "arrow_c_stream" in md
    assert "read_only_v1" in md
    assert "OOM" in md
    assert "swap" in md.lower()


def test_runner_reopen_read_only_only_for_3a_and_3b_and_records_3b_mode(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from datasets import generate_synthetic_dataset

    pq = generate_synthetic_dataset(tmp_path / "hits.parquet", num_rows=10)
    work_dir = tmp_path / "work_ro"
    work_dir.mkdir()
    sig = runner_mod._input_signature(pq, "synthetic", 10)
    runner_mod._write_input_manifest(work_dir, sig, stage_2_compacted=False)
    (work_dir / "marker").write_text("ok", encoding="utf-8")

    seen_calls: list[tuple[str, bool]] = []

    class _TrackingAdapter:
        engine_id = "treedb"

        def __init__(self) -> None:
            self.reopen_mode = "writable_v1"
            self._read_only = False

        def engine_version(self) -> str:
            return "v0.1.25"

        def load(self, *_a, **_kw) -> float:
            self._read_only = False
            self.reopen_mode = "writable_v1"
            return 0.01

        def reopen(self, _wd: Path, *, read_only: bool = False) -> float:
            self._read_only = read_only
            self.reopen_mode = "read_only_v1" if read_only else "writable_v1"
            return 0.01

        def compact(self) -> float:
            if self._read_only:
                raise RuntimeError("cannot compact on read-only handle")
            return 0.01

        def run_query(self, _qid: str, _sql: str):
            return ([(10,)], ["c"])

        def run_stage_3b(self, _cols, row_limit=None):
            return {
                "status": "ok",
                "row_count": 10,
                "extract_seconds": 0.02,
                "extract_format": "arrow_c_stream",
                "schema_cast_source": "arrow_c_stream",
            }

        def run_stage_4b(self, **_kw):
            if self._read_only:
                raise RuntimeError("cannot write OLTP on read-only handle")
            return {"status": "ok", "oltp_lookup_seconds": 0.01, "oltp_insert_seconds": 0.01}

        def close(self) -> None:
            pass

    monkeypatch.setattr(runner_mod, "collect_git_info", lambda *_a, **_kw: ({"treedb_bench": "a" * 40}, False))
    monkeypatch.setattr(runner_mod, "_resolve_cache_state", lambda _mode: ("warm", None))

    stage_to_expect_ro = {
        "stage_2_compact": False,
        "stage_3a_queries": True,
        "stage_3b_extract": True,
        "stage_4b_oltp": False,
    }
    out_dir = tmp_path / "out_ro"
    results_dir = out_dir / "results"
    results_dir.mkdir(parents=True)

    for stage, expect_ro in stage_to_expect_ro.items():
        adapter = _TrackingAdapter()
        monkeypatch.setattr(runner_mod, "build_adapter", lambda *_a, _ad=adapter, **_kw: _ad)
        res_path = results_dir / f"treedb__{stage}.json"
        args = runner_mod.build_parser().parse_args(
            [
                "--worker",
                "--tier",
                "synthetic",
                "--engine",
                "treedb",
                "--stage",
                stage,
                "--queries",
                "Q00",
                "--tries",
                "1",
                "--synthetic-rows",
                "10",
                "--parquet",
                str(pq),
                "--work-dir",
                str(work_dir),
                "--result-path",
                str(res_path),
                "--drop-caches",
                "off",
            ]
        )
        rc = runner_mod._run_worker(args)
        assert rc == 0, f"stage {stage} failed: {res_path.read_text(encoding='utf-8') if res_path.exists() else 'no json'}"
        seen_calls.append((stage, adapter._read_only))
        assert adapter._read_only is expect_ro, f"stage {stage} expected read_only={expect_ro}"
        if stage == "stage_3b_extract":
            payload = json.loads(res_path.read_text(encoding="utf-8"))
            assert payload["metadata"]["adapter_reopen_mode"] == "read_only_v1"

    # Verify report.py displays the recorded Stage 3B adapter_reopen_mode.
    rep_path, _ = report_mod.generate_reports(out_dir, out_dir)
    md = rep_path.read_text(encoding="utf-8")
    assert "| `treedb` | `read_only_v1` | `ok` |" in md


def test_report_uses_duckdb_variant_when_plain_duckdb_has_no_ok_queries(tmp_path: Path) -> None:
    out_dir = tmp_path / "rep_duck_variant"
    results_dir = out_dir / "results"
    results_dir.mkdir(parents=True)

    base = {
        "schema_version": "treedb_python_embedded_result/v1",
        "tier": "synthetic",
        "durability_mode": "strict_durable",
        "cache_state": "warm",
        "git_shas": {"treedb_bench": "abcdef1"},
        "hardware": {"os": "linux", "arch": "x86_64", "cpu_count": 4, "total_memory_bytes": 1 << 30},
        "disk_wal_excluded_bytes": 0,
        "disk_total_bytes": 0,
        "input_parquet_bytes": 100,
        "peak_rss_bytes": 100,
        "swap_in_delta": 0,
        "swap_out_delta": 0,
        "memory_limit_bytes": None,
        "reopen_mode": "warm_reopen",
        "stage": "stage_3a_queries",
        "error": None,
        "parity_sha256": None,
        "engine_version": "1.0.0",
    }
    plain_duck = {**base, "engine": "duckdb", "status": "skipped_unsupported", "timings": {}, "queries": []}
    sorted_duck = {
        **base,
        "engine": "duckdb:compacted_zstd_sorted",
        "status": "ok",
        "timings": {"query_total_seconds": 0.1},
        "queries": [{"id": "Q22", "status": "ok", "elapsed_seconds": 0.1, "row_count": 1, "result_sha256": "a" * 64, "error": None}],
    }
    treedb_row = {
        **base,
        "engine": "treedb",
        "status": "ok",
        "timings": {"query_total_seconds": 0.35},
        "queries": [{"id": "Q22", "status": "ok", "elapsed_seconds": 0.35, "row_count": 1, "result_sha256": "a" * 64, "error": None}],
    }
    (results_dir / "duckdb__stage_3a_queries.json").write_text(json.dumps(plain_duck), encoding="utf-8")
    (results_dir / "duckdb_sorted__stage_3a_queries.json").write_text(json.dumps(sorted_duck), encoding="utf-8")
    (results_dir / "treedb__stage_3a_queries.json").write_text(json.dumps(treedb_row), encoding="utf-8")

    rep_path, _ = report_mod.generate_reports(out_dir, out_dir)
    md = rep_path.read_text(encoding="utf-8")
    assert "(+0.2500s)" in md


def test_polars_sql_null_semantics_for_count_distinct_sum_and_sort(tmp_path: Path) -> None:
    import datetime as dt

    duckdb = pytest.importorskip("duckdb")
    pl = pytest.importorskip("polars")
    from adapters.polars_adapter import PolarsAdapter
    from queries import CLICKBENCH_QUERIES

    # 1. Nullable Parquet covering COUNT(DISTINCT), SUM(all-null group), and Q24/Q26 >10 rows with NULL EventTime.
    n = 15
    df = pl.DataFrame(
        {
            "UserID": [None, 1, 1, 2, None, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12],
            "RegionID": [1] * n,
            "AdvEngineID": [None] * n,
            "ResolutionWidth": [None] * n,
            "SearchPhrase": [f"p{i:02d}" for i in range(n)],
            "SearchEngineID": [1] * n,
            "ClientIP": [10] * n,
            "WatchID": [100] * n,
            "IsRefresh": [None] * n,
            "Title": ["Google news"] * n,
            "URL": ["https://example.org/a"] * n,
            "MobilePhoneModel": ["iPhone"] * n,
            "MobilePhone": [1] * n,
            "EventTime": [
                None,
                dt.datetime(2013, 7, 1, 0, 5),
                None,
                dt.datetime(2013, 7, 1, 0, 2),
                dt.datetime(2013, 7, 1, 0, 1),
                dt.datetime(2013, 7, 1, 0, 3),
                dt.datetime(2013, 7, 1, 0, 4),
                dt.datetime(2013, 7, 1, 0, 6),
                dt.datetime(2013, 7, 1, 0, 7),
                dt.datetime(2013, 7, 1, 0, 8),
                dt.datetime(2013, 7, 1, 0, 9),
                dt.datetime(2013, 7, 1, 0, 10),
                dt.datetime(2013, 7, 1, 0, 11),
                dt.datetime(2013, 7, 1, 0, 12),
                dt.datetime(2013, 7, 1, 0, 13),
            ],
        },
        schema={
            "UserID": pl.Int64,
            "RegionID": pl.Int32,
            "AdvEngineID": pl.Int16,
            "ResolutionWidth": pl.Int16,
            "SearchPhrase": pl.String,
            "SearchEngineID": pl.Int16,
            "ClientIP": pl.Int32,
            "WatchID": pl.Int64,
            "IsRefresh": pl.Int16,
            "Title": pl.String,
            "URL": pl.String,
            "MobilePhoneModel": pl.String,
            "MobilePhone": pl.Int16,
            "EventTime": pl.Datetime("us"),
        },
    )
    pq_path = tmp_path / "nullable.parquet"
    df.write_parquet(str(pq_path))

    con = duckdb.connect()
    con.execute(f"CREATE TABLE hits AS SELECT * FROM read_parquet('{pq_path}')")
    adapter = PolarsAdapter()
    adapter.load(pq_path, tmp_path / "pl_work")

    # COUNT(DISTINCT UserID) excludes NULLs (Q08, Q10, Q11, Q13, Q22)
    for qid in ("Q08", "Q10", "Q11"):
        p_rows, _ = adapter.run_query(qid, CLICKBENCH_QUERIES[qid])
        d_rows = con.execute(CLICKBENCH_QUERIES[qid]).fetchall()
        assert p_rows == d_rows, f"{qid}: polars={p_rows} duckdb={d_rows}"

    p13, _ = adapter.run_query("Q13", CLICKBENCH_QUERIES["Q13"])
    d13 = con.execute(CLICKBENCH_QUERIES["Q13"]).fetchall()
    assert len(p13) == len(d13) == 10
    assert sorted(r[1] for r in p13) == sorted(r[1] for r in d13)
    assert all(r[0] not in ("p00", "p04") for r in p13) or len([r for r in p13 if r[1] == 0]) == 0

    # Q22: all rows match except UserID has NULLs -> distinct_users must be 0 for p00/p04 (NULL UserID) and 1 otherwise.
    p22, _ = adapter.run_query("Q22", CLICKBENCH_QUERIES["Q22"])
    d22 = con.execute(CLICKBENCH_QUERIES["Q22"]).fetchall()
    assert len(p22) == len(d22) == 10
    for phrase, _url, _title, cnt, du in p22:
        expected_du = 0 if phrase in ("p00", "p04") else 1
        assert cnt == 1 and du == expected_du, f"Q22 {phrase}: cnt={cnt} du={du}"

    # SUM returns NULL (None) on all-null groups (Q02, Q29, Q30, Q31)
    p02, _ = adapter.run_query("Q02", CLICKBENCH_QUERIES["Q02"])
    assert p02[0][0] is None
    p29, _ = adapter.run_query("Q29", CLICKBENCH_QUERIES["Q29"])
    assert all(v is None for v in p29[0])
    p30, _ = adapter.run_query("Q30", CLICKBENCH_QUERIES["Q30"])
    assert p30[0][3] is None
    p31, _ = adapter.run_query("Q31", CLICKBENCH_QUERIES["Q31"])
    assert p31[0][3] is None

    # Q24 and Q26 put NULL EventTime last (matching DuckDB)
    for qid in ("Q24", "Q26"):
        p_rows, _ = adapter.run_query(qid, CLICKBENCH_QUERIES[qid])
        d_rows = con.execute(CLICKBENCH_QUERIES[qid]).fetchall()
        assert p_rows == d_rows, f"{qid}: polars={p_rows} duckdb={d_rows}"

    # Empty input: Q02 and Q29 return NULL sums
    empty_pq = tmp_path / "empty.parquet"
    df.head(0).write_parquet(str(empty_pq))
    adapter.load(empty_pq, tmp_path / "pl_empty")
    p02_empty, _ = adapter.run_query("Q02", CLICKBENCH_QUERIES["Q02"])
    assert p02_empty[0][0] is None
    p29_empty, _ = adapter.run_query("Q29", CLICKBENCH_QUERIES["Q29"])
    assert all(v is None for v in p29_empty[0])
    adapter.close()
    con.close()


def test_systemd_memory_limit_uses_user_scope_when_non_root(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(runner_mod.sys, "platform", "linux")
    monkeypatch.setattr(runner_mod.shutil, "which", lambda _name: "/usr/bin/systemd-run")
    monkeypatch.setattr(runner_mod.os, "geteuid", lambda: 1000, raising=False)
    seen_cmds: list[list[str]] = []

    class _Proc:
        def __init__(self, rc: int) -> None:
            self.returncode = rc
            self.stdout = ""
            self.stderr = ""

    def _fake_run(cmd: list[str], **_kw: object) -> _Proc:
        seen_cmds.append(list(cmd))
        return _Proc(0 if "--user" in cmd else 1)

    monkeypatch.setattr(runner_mod.subprocess, "run", _fake_run)
    ok, reason = runner_mod.check_systemd_memory_limit_support(4)
    assert ok is True and reason is None
    assert seen_cmds and "--user" in seen_cmds[0]
    # Verify the probe checks cgroup v2 memory.max & memory.swap.max rather than a no-op.
    assert str(4 * (1024 ** 3)) in seen_cmds[0][-1]
    assert "memory.swap.max" in seen_cmds[0][-1]

    # When --user scope probe reports unenforced limits (exit 2), fall back to system scope.
    fallback_cmds: list[list[str]] = []

    def _fake_run_fallback(cmd: list[str], **_kw: object) -> _Proc:
        fallback_cmds.append(list(cmd))
        return _Proc(2 if "--user" in cmd else 0)

    monkeypatch.setattr(runner_mod.subprocess, "run", _fake_run_fallback)
    ok2, reason2 = runner_mod.check_systemd_memory_limit_support(4)
    assert ok2 is True and reason2 is None
    assert len(fallback_cmds) == 2 and "--user" in fallback_cmds[0] and "--user" not in fallback_cmds[1]

    # Restore --user mode to verify _build_worker_cmd includes --user.
    monkeypatch.setattr(runner_mod.subprocess, "run", _fake_run)
    ok3, _ = runner_mod.check_systemd_memory_limit_support(4)
    assert ok3 is True

    args = runner_mod.build_parser().parse_args(
        ["--tier", "synthetic", "--engines", "duckdb", "--stages", "3a", "--memory-limit-gb", "4"]
    )
    worker_cmd = runner_mod._build_worker_cmd(
        engine_spec="duckdb",
        stage="stage_3a_queries",
        parquet_path=tmp_path / "hits.parquet",
        work_dir=tmp_path / "work",
        result_path=tmp_path / "res.json",
        args=args,
        use_systemd=True,
    )
    assert worker_cmd[:6] == [
        "systemd-run",
        "--user",
        "--scope",
        "-p",
        "MemoryMax=4G",
        "-p",
    ]
    monkeypatch.setattr(runner_mod, "_SYSTEMD_RUN_USER_MODE", False)
