import unittest
from run import validate, comparable, plan, ARMS


class Matrix(unittest.TestCase):
    def setUp(self):
        self.record = dict(arm="postgres", suite="ycsb", workload="A", status="passed",
                           clients=1, records=1000, rep=1, seed=42, profile="durable", engine_sha="abc",
                           completed=100, planned=100, errors=0, verified=True, qps=10,
                           warmup_trace="456", trace="123", checksum="verified")

    def test_pgbench_failed_transactions_are_not_latencies(self):
        from pathlib import Path
        from tempfile import TemporaryDirectory
        from types import SimpleNamespace
        from unittest.mock import MagicMock, patch
        import run

        args = SimpleNamespace(pg_bindir=Path("."), ops=2, seed=42, timeout=60)
        cell = run.Cell("pgbench", "tpcb-like", 1000, 1, 1, "pgwire-row")
        cluster = MagicMock()
        conn = cluster.connection.return_value.__enter__.return_value
        with TemporaryDirectory() as tmp, patch("run.load_text"), patch("run.subprocess.run") as invoke:
            out = Path(tmp)
            log = out / "pgbench_log.1"
            for marker, failures, message in [
                ("failed", 1, "pgbench completed 1/2 transactions, 1 failed"),
                ("serialization", 1, "pgbench completed 1/2 transactions, 1 failed"),
                ("failed", 0, "invalid pgbench transaction log"),
                ("12", 0, None),
            ]:
                with self.subTest(marker=marker, failures=failures):
                    conn.scalar.side_effect = [100000, 2, 8, 8, 8, 8]
                    log.write_text(f"0 1 23 0 1 2\n0 2 {marker} 0 1 3\n")

                    def respond(cmd, **kwargs):
                        kwargs["stdout"].write(
                            f"number of transactions actually processed: {2-failures}/2\n"
                            f"number of failed transactions: {failures} (0.000%)\ntps = 5.0\n")
                        return SimpleNamespace(returncode=0)

                    invoke.side_effect = respond
                    if message:
                        with self.assertRaisesRegex(ValueError, message):
                            run.pgbench(args, cluster, cell, {}, out)
                    else:
                        result = run.pgbench(args, cluster, cell, {}, out)
                        self.assertEqual((result["status"], result["completed"]), ("passed", 2))

    def test_disk_sample_precedes_client_cleanup(self):
        from run import ycsb_disk
        self.assertEqual(ycsb_disk({"disk_bytes_before_cleanup": 137}), 137)
        for value in (None, True, -1, 0, 123.4, "123"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                ycsb_disk({"disk_bytes_before_cleanup": value})
        with self.assertRaises(ValueError):
            ycsb_disk({"disk_bytes_after_cell": 137})

    def test_artifact_identity(self):
        from hashlib import sha256
        from pathlib import Path
        import tempfile
        import run

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            files = ["bin/server", "extension/helper.so"]
            for name in files:
                (root / name).parent.mkdir()
                (root / name).write_bytes(b"known")
            stamp = root / "stamp"
            digest = sha256(b"known").hexdigest()
            stamp.write_text("".join(f"{digest}  {name}\n" for name in files))
            self.assertEqual(run.check_artifacts(root, stamp, files), dict.fromkeys(files, digest))
            with self.assertRaises(ValueError):
                run.check_artifacts(root, stamp, files[:1])
            (root / files[1]).write_bytes(b"replaced")
            with self.assertRaises(ValueError):
                run.check_artifacts(root, stamp, files)

    def test_invalid_cell(self):
        validate(self.record)
        for k, v in (("completed", 0), ("errors", 1), ("verified", False), ("qps", 0),
                     ("status", "unsupported"), ("profile","fast"), ("qps", float("inf"))):
            with self.subTest(k=k):
                with self.assertRaises(ValueError):
                    validate(dict(self.record, **{k: v}))

    def test_comparison(self):
        arms = [dict(self.record, arm=a) for a in ARMS]
        self.assertTrue(comparable(arms, ARMS))
        self.assertFalse(comparable(arms[:-1], ARMS))
        self.assertFalse(comparable(arms + arms[:1], ARMS))
        for k in ("engine_sha", "trace", "warmup_trace", "seed", "profile", "checksum", "workload", "clients"):
            self.assertFalse(comparable(arms[1:] + [dict(arms[0], **{k: "wrong"})], ARMS))

    def test_plan(self):
        cells = list(plan("full", ["ycsb"], ARMS))
        self.assertEqual(len(cells), 3*7*3*6*6)
        self.assertEqual(len(set(cells)), len(cells))
        self.assertNotEqual(cells[0].arm, cells[6].arm)

    def test_missing_provenance(self):
        for field in ("engine_sha", "clients", "arm", "workload", "seed", "records"):
            with self.subTest(field=field):
                rows = [dict(self.record, arm=a) for a in ARMS]
                for row in rows:
                    del row[field]
                self.assertFalse(comparable(rows, ARMS))

    def test_reject_write_without_readback(self):
        for suite, workload in (("sql", "update"), ("sql","mixed_rw")):
            row = dict(self.record, suite=suite, workload=workload, trace=None)
            with self.assertRaises(ValueError):
                validate(row)

    def test_document_type_casts(self):
        from run import document_plan
        sql = "select id,bucket,payload from pgwire_t where id>=$1 and id<$2 order by id"
        fn = document_plan(lambda *_: (sql, 2))
        self.assertEqual(fn("pgwire_t", "range8"),
                         ("select id::bigint,bucket::bigint,payload::bytea from pgwire_t where id>=$1 and id<$2 order by id", 2))
        with self.assertRaises(ValueError):
            document_plan(lambda *_: ("select * from t", 0))("t", "point")

    def test_mixed_writer_count(self):
        from run import sql_operations
        self.assertEqual(sql_operations("mixed_rw", 4, 50), 175)
        self.assertEqual(sql_operations("mixed_rw", 8, 5), 45)
        self.assertEqual(sql_operations("update", 4, 50), 200)

    def test_complete_coverage(self):
        from run import groups
        rows = [dict(self.record, arm=a) for a in ARMS]
        self.assertTrue(list(groups(rows))[0]["comparable"])
        self.assertFalse(list(groups(rows[1:]))[0]["comparable"])

    def test_quantiles(self):
        from run import percentiles
        self.assertEqual(percentiles(range(100,0,-1)), {"50":50,"95":95,"99":99})

    def test_copy_bucket(self):
        import run
        from unittest.mock import MagicMock
        import struct

        f, cluster = MagicMock(), MagicMock()
        f.I64 = struct.Struct("!q")
        f.make_blob.return_value = b"a" * 128
        wire = f.Binary.return_value
        wire.timed_execute.side_effect = lambda name, params: (params[0], 0)
        wire.pq.PQntuples.return_value = 1
        wire.bytes_at.side_effect = lambda key, row, col: (key, f.I64.pack(0), f.make_blob())[col]
        with self.assertRaisesRegex(ValueError, "mismatch at 500"):
            run.verify_copy(f, cluster, "t", 1000)
        self.assertEqual(wire.pq.PQclear.call_count, 2)
        wire.bytes_at.side_effect = lambda key, row, col: (
            key, f.I64.pack(f.I64.unpack(key)[0] % 128), f.make_blob())[col]
        run.verify_copy(f, cluster, "t", 1000)

    def test_replay_repetition(self):
        import run
        from unittest.mock import MagicMock, patch
        import tempfile
        f, cluster, args = MagicMock(), MagicMock(), MagicMock()
        cluster.connection.return_value.__enter__.return_value.scalar.return_value = 1000
        args.ops = 200
        with patch.object(run, "load_text"), tempfile.TemporaryDirectory() as tmp:
            for workload, method in (("update", f.cell), ("mixed_rw", f.mixed_cell)):
                for rep in (1, 2, 3):
                    c = run.Cell("sql", workload, 1000, 4, rep, "postgres")
                    method.return_value = dict(rep=rep, qps=2, read_qps=5, write_qps=2,
                                               verified_updates=1, verified_reads=6,
                                               update_digest=str(rep), n=175)
                    self.assertEqual(run.direct(args, f, cluster, c, run.Path(tmp))["trace"], str(rep))
                    self.assertEqual(method.call_args.args[-1], rep)
                    method.return_value["rep"] = rep + 1
                    with self.assertRaisesRegex(ValueError, "repetition mismatch"):
                        run.direct(args, f, cluster, c, run.Path(tmp))

    def test_mixed_verification(self):
        import run
        from unittest.mock import MagicMock, patch
        import tempfile
        f, cluster, args = MagicMock(), MagicMock(), MagicMock()
        cluster.connection.return_value.__enter__.return_value.scalar.return_value = 1000
        args.ops = 200
        c = run.Cell("sql", "mixed_rw", 1000, 4, 1, "postgres")
        r = dict(rep=1, read_qps=5, write_qps=2, verified_updates=1, update_digest="digest", n=175)
        with patch.object(run, "load_text"), tempfile.TemporaryDirectory() as tmp:
            for count in (None, 5, 6):
                f.mixed_cell.return_value = dict(r, verified_reads=count)
                if count != 6:
                    with self.assertRaisesRegex(ValueError, "mixed readback"):
                        run.direct(args, f, cluster, c, run.Path(tmp))
                else:
                    self.assertTrue(run.direct(args, f, cluster, c, run.Path(tmp))["verified"])
                self.assertTrue(f.mixed_cell.call_args.kwargs["verify_reads"])

    @unittest.skipUnless(__import__("sys").platform == "linux", "Linux subreaper")
    def test_worker_failure(self):
        import subprocess
        import sys
        from pathlib import Path
        # Use a dedicated coordinator, never adopt children of the test runner.
        subprocess.run([sys.executable, "-B", "-c", """
import os, signal, time, run
from types import SimpleNamespace
args = SimpleNamespace(timeout=1, sha="sha", seed=42)
c = run.Cell("ycsb", "A", 1000, 1, 1, "postgres")
signal.signal(signal.SIGALRM, run.expired)
def fail(*_):
    os._exit(7)
def detach(*_):
    r, w = os.pipe()
    if not os.fork():
        os.setsid()
        os.close(r)
        os.write(w, b"1")
        time.sleep(30)
        os._exit(1)
    os.close(w)
    assert os.read(r, 1)
    os.close(r)
    return dict(status="passed")
def stall(*_):
    time.sleep(30)
for fn, reason in [(fail, "wait status"), (detach, "left live"), (stall, "deadline")]:
    run.run_cell = fn
    if fn == stall:
        args.timeout = -149  # one-second coordinator deadline
    row = run.isolated(args, None, c, None)
    assert row["status"] == "failed" and reason in row["reason"], row
    assert row.get("cleanup_complete", True)
    try:
        os.waitpid(-1, os.WNOHANG)
    except ChildProcessError:
        continue
    raise AssertionError("live or unreaped descendants")
"""], cwd=Path(__file__).parent, check=True, timeout=20)

    def test_read_evidence_is_mandatory(self):
        for workload, proof in (("COPY", {"verified_copy_rows": 3}),
                                ("mixed_rw", {"verified_reads": 6, "per_reader": 50})):
            r = dict(self.record, suite="sql", workload=workload, clients=4,
                     planned=175, completed=175)
            with self.assertRaises(ValueError):
                validate(r)
            validate(dict(r, **proof))

    def test_required_harness(self):
        from unittest.mock import MagicMock
        import run
        f = MagicMock()
        run.check_harness(f)
        f.mixed_cell = lambda a, b, c, d, e, write_state: None
        with self.assertRaisesRegex(ValueError, "cell API"):
            run.check_harness(f)
        del f.install_run_signal_handlers
        with self.assertRaisesRegex(ValueError, "install_run_signal_handlers"):
            run.check_harness(f)

    @unittest.skipUnless(__import__("sys").platform == "linux", "Linux subreaper")
    def test_first_cancellation_during_teardown(self):
        import subprocess
        import sys
        from pathlib import Path
        subprocess.run([sys.executable, "-B", "-c", """
import os, signal, run
from types import SimpleNamespace
args = SimpleNamespace(timeout=1, sha="sha", seed=42)
c = run.Cell("ycsb", "A", 1000, 1, 1, "postgres")
drain = run.drain_children
finished = []
def cancel(signum, _):
    raise SystemExit(signum)
def drain_with_signal():
    os.kill(os.getpid(), sig)
    result = drain()
    finished.append(sig)
    return result
run.run_cell = lambda *_: dict(status="passed")
run.drain_children = drain_with_signal
for sig in (signal.SIGTERM, signal.SIGINT):
    signal.signal(sig, cancel)
    try:
        run.isolated(args, None, c, None)
    except SystemExit as exc:
        assert exc.code == sig and finished == [sig], (exc, finished)
    else:
        raise AssertionError("lost cancellation")
    finished.clear()
"""], cwd=Path(__file__).parent, check=True, timeout=15)

    @unittest.skipUnless(__import__("sys").platform == "linux", "Linux subreaper")
    def test_coordinator_cancel_during_wait(self):
        import subprocess
        import sys
        from pathlib import Path
        subprocess.run([sys.executable, "-B", "-c", """
import os, signal, time, run
from types import SimpleNamespace
def cancel(sig, _):
    raise SystemExit(sig)
def stall(*_):
    os.kill(os.getppid(), signal.SIGTERM)
    time.sleep(30)
signal.signal(signal.SIGTERM, cancel)
run.run_cell = stall
try:
    run.isolated(SimpleNamespace(timeout=30, sha="sha", seed=42), None,
                 run.Cell("ycsb", "A", 1000, 1, 1, "postgres"), None)
except SystemExit as exc:
    assert exc.code == signal.SIGTERM, exc
else:
    raise AssertionError("cancellation lost")
try:
    os.waitpid(-1, os.WNOHANG)
except ChildProcessError:
    pass
else:
    raise AssertionError("worker still present")
"""], cwd=Path(__file__).parent, check=True, timeout=15)

    def test_checkout_guards(self):
        from pathlib import Path
        import os
        import subprocess
        import tempfile
        import shutil

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            for name in ("engine", "bench", "fdw", "prefix", "stubs"):
                (root / name).mkdir()
            (root / "pg-alias").symlink_to(root / "prefix", target_is_directory=True)
            builder = root / "bench/build.sh"
            shutil.copy(Path(__file__).with_name("build.sh"), builder)
            (root / "fdw/build.sh").write_text('test "$1" = "$2/pg17" || exit 12\ntouch "$1/local-extension"\necho first > "$2/engine.sha"\n')
            for name, code in {
                "go": """
case "$1" in
  list) echo "$ROOT/engine" ;;
  build) touch "$ROOT/moved" ;;
esac
""",
                "git": """
case "$3 $4" in
  'rev-parse --show-toplevel') echo "$ROOT/bench" ;;
  'rev-parse HEAD')
    if [[ -f "$ROOT/moved" && "$2" == "$ROOT/$FAIL" ]]; then echo second; else echo first; fi ;;
  'status --porcelain') if [[ "$FAIL" == status ]]; then exit 128; fi ;;
  *) exit 75 ;;
esac
"""
            }.items():
                exe = root / "stubs" / name
                exe.write_text("#!/bin/bash\n" + code)
                exe.chmod(0o700)
            env = dict(os.environ, ROOT=str(root), ENGINE_DIR=str(root / "engine") + "/", FDW_DIR=str(root / "fdw"),
                       PG_PRIVATE_PREFIX=str(root / "pg-alias"), GO_P="1",
                       PATH=str(root / "stubs") + os.pathsep + os.environ["PATH"])
            for failure in ("status", "engine", "fdw", "bench"):
                (root / "moved").unlink(missing_ok=True)
                out = root / ("out-" + failure)
                result = subprocess.run(["bash", builder, out], env=dict(env, FAIL=failure), capture_output=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual((root / "moved").exists(), failure != "status", result.stderr)
                self.assertFalse((out / "bench.sha").exists(), (failure, result.stderr))
                self.assertFalse((out / "fdw.sha").exists())
                self.assertFalse((out / "pg17").is_symlink())
                self.assertFalse((root / "prefix/local-extension").exists())
                self.assertEqual((out / "pg17/local-extension").exists(), failure != "status")
