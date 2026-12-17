"""Run fresh, matched TreeDB and PostgreSQL cells on a leased Linux host."""
import argparse
import contextlib
import ctypes
import hashlib
import importlib.util
import inspect
import json
import math
import os
from pathlib import Path
import platform
import re
import resource
import secrets
import select
import signal
import subprocess
import struct
import sys
import tempfile
import shutil
import itertools
import time
from typing import NamedTuple

ARMS = ("postgres", "postgres-fdw", "pgwire-row", "pgwire-document", "nativewire", "embedded-sql")
SUITES = {"ycsb": tuple("ABCDEF"), "pgbench": ("select-only", "tpcb-like"),
          "sql": ("point", "range8", "range128", "secondary", "secondary_keyonly", "update", "mixed_rw", "COPY")}


class Cell(NamedTuple):
    suite: str
    workload: str
    records: int
    clients: int
    rep: int
    arm: str


def plan(preset, suites, arms):
    smoke = preset == "smoke"
    for rows in ([1000] if smoke else [64000, 1000000, 10000000]):
        for clients in ([1, 4] if smoke else [1, 4, 8, 16, 32, 64, 128]):
            for suite in suites:
                for workload in SUITES[suite]:
                    for i in range(1 if smoke else 3):
                        shift = i % len(arms)
                        for arm in arms[shift:] + arms[:shift]:
                            yield Cell(suite, workload, rows, clients, i + 1, arm)


def validate(r):
    if (r["status"] != "passed" or r["profile"] != "durable" or r["errors"] != 0
            or r["verified"] is not True or r["completed"] <= 0 or r["completed"] != r["planned"]
            or not math.isfinite(r["qps"]) or r["qps"] <= 0):
        raise ValueError("unqualified cell")
    if r["suite"] == "sql" and r["workload"] in ("update", "mixed_rw") and not r.get("trace"):
        raise ValueError("missing SQL write digest")
    if r["suite"] == "sql" and r["workload"] == "mixed_rw":
        n = r.get("per_reader", 0)
        if (n <= 0 or r["clients"] < 2 or sql_operations("mixed_rw", r["clients"], n) != r["planned"]
                or r.get("verified_reads") != (r["clients"] - 1) * ((n + 31) // 32)):
            raise ValueError("missing mixed read evidence")
    if r["suite"] == "sql" and r["workload"] == "COPY" and r.get("verified_copy_rows") != 3:
        raise ValueError("missing COPY evidence")
    if r["suite"] == "ycsb" and (not r["trace"] or not r["warmup_trace"] or not r["checksum"]):
        raise ValueError("missing YCSB trace or readback")


def comparable(rows, arms):
    try:
        if not arms or len(rows) != len(arms) or {r["arm"] for r in rows} != set(arms):
            return False
        fields = ("engine_sha", "suite", "workload", "records", "clients", "rep", "seed", "planned", "profile")
        for r in rows:
            validate(r)
            if not r["engine_sha"] or r["workload"] not in SUITES[r["suite"]]:
                return False
        return (all(len({r[key] for r in rows}) == 1 for key in fields)
                and all(len({r.get(key) for r in rows}) == 1 for key in
                        ("trace", "warmup_trace", "checksum", "account_rows", "scale", "unit")))
    except (ValueError, KeyError, TypeError):
        return False

def unsupported(c):
    if c.suite == "ycsb":
        return None
    if c.arm == "nativewire":
        return "document protocol has no SQL execution"
    if c.arm == "embedded-sql":
        return "in-process SQL has no libpq endpoint; see standalone FDW replay for embedded subset"
    if c.arm == "pgwire-document" and c.workload == "COPY":
        return "document COPY text stores strings, binary COPY requires typed row schema"
    if c.arm == "pgwire-document" and c.suite == "pgbench":
        return "stock pgbench requires typed primary keys and NOT NULL, unsupported on BSON documents"
    if c.suite == "pgbench" and c.arm == "postgres-fdw":
        return "treedb_ipc exposes the fixed three-column store, not pgbench's four-table schema"
    if c.workload == "mixed_rw" and c.clients == 1:
        return "mixed requires a writer and at least one reader"
    if c.workload == "COPY" and c.clients != 1:
        return "text COPY loader is single stream"
    return None


def command(argv, **kwargs):
    return subprocess.check_output(argv, text=True, timeout=30, **kwargs).strip()


def harness(args):
    folder = args.fdw / "harness"
    sys.path.insert(0, str(folder))
    spec = importlib.util.spec_from_file_location("fdw_replay", folder / "run.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    check_harness(module)
    return module


def check_harness(module):
    required = ("install_run_signal_handlers", "build_metadata", "dir_bytes", "stop_child",
                "PGWireServer", "PGWireCluster", "Owner", "Cluster", "Binary", "prep",
                "make_blob", "qplan", "mixed_cell", "cell")
    for name in required:
        if not callable(getattr(module, name, None)):
            raise ValueError(f"incompatible FDW harness, missing {name}")
    if not callable(getattr(getattr(module, "I64", None), "pack", None)):
        raise ValueError("incompatible FDW harness, missing I64.pack")
    try:
        inspect.signature(module.mixed_cell).bind(*([None] * 5), write_state={}, clients=4, verify_reads=True)
        inspect.signature(module.cell).bind(*([None] * 7), write_state={})
    except TypeError as exc:
        raise ValueError("incompatible FDW cell API") from exc


def check_artifacts(root, stamp, names):
    digests = {}
    for name in names:
        with (root / name).open("rb") as artifact:
            digests[name] = hashlib.file_digest(artifact, "sha256").hexdigest()
    if stamp.read_text() != "".join(f"{digest}  {name}\n" for name, digest in digests.items()):
        raise ValueError("incomplete or mismatched build artifacts in " + stamp.name)
    return digests


def manifest(args, f):
    def revision(repo, filename):
        sha = command(["git", "-C", repo, "rev-parse", "HEAD"])
        if (sha != (args.bin / filename).read_text().strip()
                or command(["git", "-C", repo, "status", "--porcelain"])):
            raise ValueError("dirty or mismatched checkout " + str(repo))
        return sha
    if not re.fullmatch("[0-9a-f]{40}", args.sha) or (args.bin / "engine.sha").read_text().strip() != args.sha:
        raise ValueError("engine revision mismatch")
    binaries = {k: args.bin / k for k in ("pg_ycsb", "treedb-native-server", "owner", "treedb-pgwire", "native-sql-bench")}
    binary_hashes = check_artifacts(args.bin, args.bin / "binaries.sha256",
                                    ["pg_ycsb", "treedb-native-server", "treedb-pgwire", "native-sql-bench", "owner"])
    extension_hashes = check_artifacts(args.prefix, args.bin / "extension.sha256",
                                      ["usr/lib/postgresql/17/lib/treedb_ipc.so",
                                       "usr/share/postgresql/17/extension/treedb_ipc.control",
                                       "usr/share/postgresql/17/extension/treedb_ipc--0.1.sql"])
    return dict(engine_sha=args.sha, sha256={**binary_hashes, **extension_hashes},
                benchmark=revision(Path(__file__).parent, "bench.sha"),
                integrations=revision(args.fdw, "fdw.sha"), binaries=f.build_metadata(binaries, args.sha),
                postgres=command([args.pg_bindir / "postgres", "--version"]),
                pgbench=command([args.pg_bindir / "pgbench", "--version"]),
                cpu=command(["lscpu"]), kernel=platform.release(), host=platform.node(),
                ram=Path("/proc/meminfo").read_text().splitlines()[0], seed=args.seed,
                settings=dict(go_p=os.getenv("GOMAXPROCS"), preset=args.preset, payload_bytes=128, scan_length=8, load_batch=2000,
                              pgwire_bench_tuning=True, fdw_owner_max_connections=140, ops=args.ops, timeout=args.timeout))


@contextlib.contextmanager
def endpoint(args, f, c, area, out):
    with contextlib.ExitStack() as stack:
        if c.arm == "embedded-sql":
            yield None, ["-dir", str(area / "db")], {}
            return
        if c.arm == "nativewire":
            proc = subprocess.Popen([args.bin / "treedb-native-server", "-dir", area / "db",
                                     "-addr", "127.0.0.1:0", "-profile", "command_wal_durable"],
                                    stdout=subprocess.PIPE, stderr=stack.enter_context((out / "native.log").open("wb")))
            stack.callback(f.stop_child, proc, False)
            if not select.select([proc.stdout], [], [], 30)[0]:
                raise TimeoutError("native startup")
            addr = proc.stdout.readline().decode().strip().split()[-1]
            if not re.fullmatch(r"127\.0\.0\.1:\d+", addr):
                raise RuntimeError("unexpected native server address")
            yield None, ["-native-addr", addr], {}
            return
        flags = []
        if c.arm.startswith("pgwire"):
            mode = c.arm.split("-")[1]
            durability = "durable" if mode == "document" else "command-wal-durable"
            srv = f.PGWireServer(area, out, args.bin / "treedb-pgwire", durability, mode)
            stack.callback(srv.stop)
            srv.start()
            cluster = f.PGWireCluster(srv.port)
            flags = ["-server-durability", durability]
        else:
            if c.arm == "postgres-fdw":
                os.environ["FDWIPC_SECRET"] = secrets.token_hex(32)
                owner = f.Owner(area, "unix", out, args.bin / "owner", max_connections=140)
                stack.callback(owner.logs.close)
                stack.callback(owner.stop)
                owner.start()
                flags = ["-precreated", "-server-durability", "command-wal-durable"]
            cluster = stack.enter_context(f.Cluster(argparse.Namespace(
                pg_bindir=args.pg_bindir, pg_sharedir=args.pg_sharedir, work_dir=area, output=out, max_connections=max(100, c.clients + 12)), "matrix"))
            with cluster.connection() as conn:
                if int(conn.scalar("SHOW server_version_num")) // 10000 != 17:
                    raise ValueError("requires PG17")
                if c.arm == "postgres-fdw":
                    conn.query("CREATE EXTENSION treedb_ipc")
                    conn.query("CREATE SERVER svc FOREIGN DATA WRAPPER treedb_ipc")
                    table = "ycsb" if c.suite == "ycsb" else "ipc_t"
                    conn.query(f"CREATE FOREIGN TABLE {table} (id bigint NOT NULL, bucket bigint NOT NULL, "
                               "payload bytea NOT NULL) SERVER svc OPTIONS (store 'bench')")
        dsn = f"host=127.0.0.1 port={cluster.port} user=treedb_harness dbname=postgres sslmode=disable"
        if cluster.password:
            dsn += " password=" + cluster.password
        yield cluster, flags, {"PG_YCSB_DSN": dsn, "PGPASSWORD": cluster.password}


def ycsb_disk(raw):
    size = raw.get("disk_bytes_before_cleanup")
    if type(size) is not int or size <= 0:
        raise ValueError("missing or invalid YCSB disk usage before cleanup")
    return size


def ycsb(args, c, flags, env, out, area):
    cmd = [args.bin / "pg_ycsb", "-engine-sha", args.sha, "-arm", c.arm, "-workload", c.workload,
           "-records", str(c.records), "-clients", str(c.clients), "-ops", str(args.ops),
           "-warmup-ops", str(max(c.clients, args.ops // 10)), "-seed", str(args.seed),
           "-payload-bytes", "128", "-scan-length", "8", "-load-batch", "2000",
           "-measure-dir", str(area.resolve()), "-timeout", str(args.timeout) + "s", *flags]
    with (out / "client.log").open("wb") as log:
        proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=log, env={**os.environ, **env}, timeout=args.timeout+10)
    (out / "client.json").write_bytes(proc.stdout)
    r = json.loads(proc.stdout)
    if (r["engine_sha"], r["arm"], r["workload"]) != (args.sha, c.arm, c.workload):
        raise ValueError("client provenance mismatch")
    if proc.returncode == 2 and r["status"] == "unsupported" and not r.get("cleanup_error"):
        return dict(status="unsupported", reason=r["reason"], raw=r)
    cfg = r["config"]
    if (cfg["records"], cfg["clients"], cfg["seed"], cfg["ops"], cfg["payload_bytes"], cfg["scan_length"],
            cfg["load_batch"], cfg["warmup_ops"]) != (c.records, c.clients, args.seed, args.ops, 128, 8, 2000,
                                                        max(c.clients, args.ops // 10)):
        raise ValueError("workload config mismatch")
    m, v = r["measurement"], r["verification"]
    ok = (proc.returncode == 0 and r["status"] == "passed" and not r.get("cleanup_error")
          and m["planned"] == args.ops and r["warmup"]["planned"] == cfg["warmup_ops"]
          and r["load"]["acknowledged_rows"] == c.records and r["warmup"]["completed"] == r["warmup"]["planned"]
          and r["load"]["attempted_rows"] == c.records and v["actual_rows"] >= c.records
          and all(r[k]["timeouts"] == 0 and r[k]["attempted"] == r[k]["completed"] for k in ("warmup", "measurement"))
          and v["passed"] and v["checked_rows"] == v["expected_rows"] == v["actual_rows"]
          and v.get("expected_checksum") == v.get("actual_checksum"))
    return dict(status="passed" if ok else "failed", raw=r, profile=r["durability"], verified=ok,
                planned=args.ops, completed=m["completed"], qps=m["ops_per_second"], trace=m["trace_checksum"],
                warmup_trace=r["warmup"]["trace_checksum"],
                checksum=v.get("actual_checksum"), errors=sum(r[k]["errors"] for k in ("load", "warmup", "measurement")))


def load_text(conn, table, columns, count, row):
    from test_engines import copy_text
    samples = []
    for start in range(0, count, 2000):
        data = "".join(row(k) + "\n" for k in range(start, min(start+2000, count)))
        begin = time.monotonic_ns()
        copy_text(conn, f"COPY {table} ({columns}) FROM STDIN", data.encode())
        samples.append((time.monotonic_ns() - begin) / 1000)
    return samples


def percentiles(samples):
    times = sorted(samples)
    return {str(p): times[math.ceil(len(times)*p/100)-1] for p in (50, 95, 99)}


def sql_operations(workload, clients, per_client):
    # FDW replay uses one writer doing half as many operations as a reader.
    if workload == "mixed_rw":
        return (clients-1) * per_client + max(10, per_client // 2)
    return clients * per_client


def document_plan(original):
    # One private replay module per fork. Keep predicates, parameter types
    # and column order untouched. Document projections default to text OIDs.
    def plan(table, op, payload_bytes=128):
        sql, arity = original(table, op, payload_bytes)
        if op == "update":
            return sql, arity
        columns = "id,bucket" + ("" if op == "secondary_keyonly" else ",payload")
        typed = "id::bigint,bucket::bigint" + ("" if op == "secondary_keyonly" else ",payload::bytea")
        if not sql.startswith("select " + columns + " from "):
            raise ValueError("unrecognized replay projection")
        return sql.replace(columns, typed, 1), arity
    return plan


def verify_copy(f, cluster, table, count):
    with cluster.connection() as conn:
        wire = f.Binary(conn)
        f.prep(wire, "verify_copy", f"select id,bucket,payload from {table} where id=$1", 1)
        for k in (0, count // 2, count - 1):
            key = f.I64.pack(k)
            res, _ = wire.timed_execute("verify_copy", (key,))
            try:
                wire.check(res, 2)
                expected = (key, f.I64.pack(k % 128), f.make_blob(k, 128))
                if wire.pq.PQntuples(res) != 1 or tuple(wire.bytes_at(res, 0, i) for i in range(3)) != expected:
                    raise ValueError(f"COPY readback mismatch at {k}")
            finally:
                wire.pq.PQclear(res)


def direct(args, f, cluster, c, out):
    table = {"postgres": "heap_t", "postgres-fdw": "ipc_t"}.get(c.arm, "pgwire_t")
    if c.arm == "pgwire-document":
        f.qplan = document_plan(f.qplan)
    state = {}
    n = max(1, args.ops // c.clients)
    with (out / "replay.jsonl").open("w") as log, contextlib.redirect_stdout(log):
        with cluster.connection() as conn:
            if table != "ipc_t":
                if c.arm == "pgwire-document":
                    conn.query(f"CREATE TABLE {table} (id bigint, bucket bigint, payload bytea) ENGINE = document WITH (document_format='bson')")
                    conn.query(f"CREATE UNIQUE INDEX idx_id ON {table} (id ASC) WITH (value_type='int64')")
                else:
                    conn.query(f"CREATE TABLE {table} (id bigint NOT NULL PRIMARY KEY, bucket bigint NOT NULL, payload bytea NOT NULL)")
                conn.query(f"CREATE INDEX idx_bucket ON {table} (bucket, id)")
            t0 = time.monotonic()
            if c.arm == "pgwire-document":
                # COPY into schemaless collections cannot preserve typed numbers.
                for start in range(0, c.records, 2000):
                    rows = (f"({k}::bigint,{k%128}::bigint,'\\x{f.make_blob(k,128).hex()}'::bytea)"
                            for k in range(start, min(c.records, start+2000)))
                    conn.query(f"INSERT INTO {table} (id,bucket,payload) VALUES " + ",".join(rows))
            else:
                samples = load_text(conn, table, "id, bucket, payload", c.records,
                          lambda k: f"{k}\t{k%128}\t\\\\x{f.make_blob(k,128).hex()}")
            load_seconds = time.monotonic() - t0
            if int(conn.scalar(f"SELECT count(*) FROM {table}")) != c.records:
                raise ValueError("COPY cardinality mismatch")
        if c.workload == "COPY":
            verify_copy(f, cluster, table, c.records)
            return dict(status="passed", batch_latency_us=percentiles(samples), batches=len(samples),
                        qps=c.records/load_seconds, unit="rows/s", completed=c.records,
                        planned=c.records, verified=True, verified_copy_rows=3, errors=0, load_seconds=load_seconds)
        evidence = {}
        if c.workload == "mixed_rw":
            r = f.mixed_cell(cluster, table, c.records, n, c.rep, write_state=state,
                             clients=c.clients, verify_reads=True)
            if r.get("verified_reads") != (c.clients - 1) * ((n + 31) // 32):
                raise ValueError("incomplete mixed readback")
            evidence.update(per_reader=n, verified_reads=r["verified_reads"])
            qps = r["read_qps"] + r["write_qps"]
        else:
            r = f.cell(cluster, table, c.workload, c.clients, c.records, n, c.rep, write_state=state)
            qps = r["qps"]
        if r.get("rep") != c.rep:
            raise ValueError("SQL replay repetition mismatch")
        if c.workload in ("update", "mixed_rw") and not (r.get("verified_updates") and r.get("update_digest")):
            raise ValueError("missing write evidence")
        return dict(status="passed", raw=r, qps=qps, errors=0, verified=True, trace=r.get("update_digest"),
                    completed=r["n"], planned=sql_operations(c.workload, c.clients, n), load_seconds=load_seconds,
                    **evidence)


def pgbench_results(text, out, planned):
    # pgbench can exit zero with failed transactions and nonnumeric log entries.
    processed = re.search(r"^number of transactions actually processed: (\d+)/(\d+)$", text, re.M)
    failed = re.search(r"^number of failed transactions: (\d+)\b", text, re.M)
    if not processed or not failed:
        raise ValueError("missing pgbench transaction counts")
    completed, total = map(int, processed.groups())
    errors = int(failed[1])
    if errors or completed != planned or total != planned:
        raise ValueError(f"pgbench completed {completed}/{total} transactions, {errors} failed (planned {planned})")
    times = []
    for f in out.glob("pgbench_log.*"):
        for row in f.read_text().splitlines():
            fields = row.split()
            if len(fields) < 3 or not fields[2].isdecimal():
                raise ValueError("invalid pgbench transaction log")
            times.append(int(fields[2]))
    if len(times) != planned:
        raise ValueError("incomplete pgbench transaction logs")
    qps = float(re.search(r"^tps = ([0-9.]+)", text, re.M)[1])
    return qps, sorted(times)


def pgbench(args, cluster, c, env, out):
    scale = max(1, c.records // 100000)
    cmd = [args.pg_bindir / "pgbench", "-h", "127.0.0.1", "-p", str(cluster.port), "-U", "treedb_harness", "-n"]
    def invoke(params, name):
        with (out / name).open("w") as log:
            proc = subprocess.run([*cmd, *params, "postgres"], cwd=out, stdout=log, stderr=subprocess.STDOUT,
                                  timeout=args.timeout, env={**os.environ, **env, "PGSSLMODE": "disable", "LC_ALL": "C"})
        if proc.returncode:
            message = next((line for line in (out / name).read_text().splitlines() if "ERROR:" in line), "")
            raise RuntimeError("pgbench failed during " + name + " " + message)
        return (out / name).read_text()
    # Precreate the stock schema on fresh databases. Neither multi-table DROP
    # nor PostgreSQL's fillfactor storage option is portable to pgwire.
    with cluster.connection() as conn:
        for name, columns in (
            ("branches", "bid int NOT NULL PRIMARY KEY, bbalance int, filler char(88)"),
            ("tellers", "tid int NOT NULL PRIMARY KEY, bid int, tbalance int, filler char(84)"),
            ("accounts", "aid int NOT NULL PRIMARY KEY, bid int, abalance int, filler char(84)"),
            ("history", "tid int, bid int, aid int, delta int, mtime timestamp, filler char(22)"),
        ):
            suffix = " ENGINE = row" if c.arm == "pgwire-row" else ""
            conn.query(f"CREATE TABLE pgbench_{name} ({columns})" + suffix)
        # Stock pgbench -I g emits a multi-table TRUNCATE even on fresh DBs.
        load_text(conn, "pgbench_branches", "bid, bbalance, filler", scale,
                  lambda k: f"{k+1}\t0\t")
        load_text(conn, "pgbench_tellers", "tid, bid, tbalance, filler", scale*10,
                  lambda k: f"{k+1}\t{k//10+1}\t0\t")
        load_text(conn, "pgbench_accounts", "aid, bid, abalance, filler", scale*100000,
                  lambda k: f"{k+1}\t{k//100000+1}\t0\t")
    with cluster.connection() as conn:
        records = int(conn.scalar("SELECT count(*) FROM pgbench_accounts"))
    if records != scale*100000:
        raise ValueError("wrong account count")
    n = max(1, args.ops // c.clients)
    text = invoke(["-s", str(scale), "-c", str(c.clients), "-j", str(min(c.clients, 8)), "-t", str(n),
                   "-M", "prepared", "-b", c.workload, "--random-seed=" + str(args.seed), "-l"], "pgbench.log")
    qps, times = pgbench_results(text, out, c.clients*n)
    with cluster.connection() as conn:
        if c.workload == "select-only":
            for aid in (1, records // 2, records):
                if int(conn.scalar(f"SELECT abalance FROM pgbench_accounts WHERE aid={aid}")) != 0:
                    raise ValueError("incorrect select-only balance")
            if int(conn.scalar("SELECT count(*) FROM pgbench_history")) != 0:
                raise ValueError("unexpected writes in select-only workload")
        if c.workload == "tpcb-like":
            history = int(conn.scalar("SELECT count(*) FROM pgbench_history"))
            if history != len(times):
                raise ValueError("history readback failed")
            totals = [int(conn.scalar(f"SELECT sum({col}) FROM pgbench_{table}")) for col, table in
                      [("abalance", "accounts"), ("bbalance", "branches"), ("tbalance", "tellers"), ("delta", "history")]]
            if len(set(totals)) != 1:
                raise ValueError("account totals disagree")
    return dict(status="passed", account_rows=records, scale=scale, qps=qps, verified=True,
                planned=c.clients*n, completed=len(times), errors=0,
                latency_us=percentiles(times))


def usage():
    return sum(x.ru_utime + x.ru_stime for x in (resource.getrusage(resource.RUSAGE_SELF),
                                                  resource.getrusage(resource.RUSAGE_CHILDREN)))


def run_cell(args, f, c, out):
    r = dict(**c._asdict(), engine_sha=args.sha, profile="durable", seed=args.seed if c.suite != "sql" else None)
    r["durability_setting"] = {"postgres": "fsync+synchronous_commit+full_page_writes",
                              "pgwire-document": "durable"}.get(c.arm, "command-wal-durable")
    reason = unsupported(c)
    if reason:
        return dict(r, status="unsupported", reason=reason)
    out.mkdir()
    # Adopt postmasters detached by pg_ctl to include their CPU and RSS in wait accounting.
    if ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) != 0:  # PR_SET_CHILD_SUBREAPER
        raise RuntimeError("requires Linux child subreaper support")
    start = time.monotonic()
    cpu = usage()
    area = Path(tempfile.mkdtemp(prefix="pg-matrix-", dir=args.work_dir))
    try:
        signal.alarm(args.timeout)
        with endpoint(args, f, c, area, out) as (cluster, flags, env):
            if c.suite == "ycsb":
                r.update(ycsb(args, c, flags, env, out, area))
            elif c.suite == "pgbench":
                r.update(pgbench(args, cluster, c, env, out))
            else:
                r.update(direct(args, f, cluster, c, out))
            if r["status"] == "passed":
                validate(r)
                if c.suite == "ycsb":
                    # The client owns cleanup, even for in-process Embedded SQL.
                    r["disk_bytes_after_cell"] = ycsb_disk(r["raw"])
                else:
                    time.sleep(0.25)
                    r["disk_bytes_after_cell"] = f.dir_bytes(area)
        signal.alarm(0)
        with contextlib.suppress(ChildProcessError):
            while True:
                if os.waitpid(-1, os.WNOHANG)[0] == 0:
                    raise RuntimeError("unreaped service after cleanup")
        shutil.rmtree(area)
    except Exception as exc:
        signal.alarm(0)
        r.update(status="failed", exception=type(exc).__name__, preserved_area=str(area))
        # Exception messages and environment values can include the PG password.
        if isinstance(exc, (ValueError, RuntimeError, TimeoutError, AssertionError, struct.error)) and not re.search(
                "postgres:|postgresql:|password|secret|dsn", str(exc), re.I):
            r.update(reason=str(exc)[:400])
    finally:
        signal.alarm(0)
    r.update(wall_seconds=time.monotonic()-start, process_cpu_seconds=usage()-cpu,
             max_child_rss_kib=resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss)
    return r


def drain_children(grace=5):
    """Reap adopted services, including postmasters detached from the worker session.

    Only the dedicated, single-threaded coordinator calls this, between cells.
    A child cannot recycle its PID until this process has waited for it.
    """
    pid = os.getpid()
    children = Path(f"/proc/self/task/{pid}/children")
    stray = False
    for sig in (signal.SIGTERM, signal.SIGKILL):
        until = time.monotonic() + grace
        sent = set()
        while True:
            try:
                while os.waitpid(-1, os.WNOHANG)[0]:
                    pass
            except ChildProcessError:
                return stray, True
            stray = True
            for child in map(int, children.read_text().split()):
                if child not in sent:
                    with contextlib.suppress(ProcessLookupError):
                        os.kill(child, sig)
                    sent.add(child)
            if time.monotonic() >= until:
                break
            time.sleep(0.05)
    return stray, False


STOP_SIGNALS = {signal.SIGINT, signal.SIGTERM}


@contextlib.contextmanager
def protected_worker():
    # Keep cancellation masked in the coordinator from fork through cleanup.
    # The worker restores normal delivery. The coordinator observes pending
    # signals during the wait and delivers them after reaping the worker.
    mask = signal.pthread_sigmask(signal.SIG_BLOCK, STOP_SIGNALS)
    try:
        yield mask
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, mask)


def isolated(args, f, c, out):
    if unsupported(c):
        return run_cell(args, f, c, out)
    # Also adopt grandchildren if the worker crashes or times out during teardown.
    if ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) != 0:
        raise RuntimeError("requires Linux child subreaper support")
    failed = dict(**c._asdict(), engine_sha=args.sha, profile="durable",
                  seed=args.seed if c.suite != "sql" else None,
                  status="failed", errors=1, verified=False)
    with tempfile.TemporaryFile() as result:
        with protected_worker() as mask:
            pid = os.fork()
            if not pid:
                try:
                    os.setsid()
                    signal.pthread_sigmask(signal.SIG_SETMASK, mask)
                    row = run_cell(args, f, c, out)
                    result.write(json.dumps(row, allow_nan=False).encode())
                    result.flush()
                    os._exit(0)
                except BaseException:
                    os._exit(1)
            try:
                deadline = time.monotonic() + args.timeout + 150
                while True:
                    if signal.sigpending() & STOP_SIGNALS:
                        row = dict(failed, reason="cancelled")
                        break
                    done, status = os.waitpid(pid, os.WNOHANG)
                    if done:
                        if status:
                            row = dict(failed, reason=f"worker wait status {status}")
                        else:
                            result.seek(0)
                            try:
                                row = json.load(result)
                            except (ValueError, UnicodeError):
                                row = dict(failed, reason="invalid worker result")
                        break
                    if time.monotonic() >= deadline:
                        row = dict(failed, reason="worker deadline exceeded")
                        break
                    time.sleep(0.05)
            finally:
                try:
                    stray, clean = drain_children()
                except OSError:
                    stray, clean = True, False
        if stray:
            row.update(status="failed", verified=False, errors=1, cleanup_complete=clean)
            row.setdefault("reason", "worker left live services")
        return row


def groups(records):
    def key(r):
        return tuple(r[k] for k in Cell._fields[:-1])
    for k, entries in itertools.groupby(records, key):
        rows = list(entries)
        required = [arm for arm in ARMS if not unsupported(Cell(*k, arm))]
        yield dict(zip(Cell._fields[:-1], k), required=required,
                   comparable=comparable([r for r in rows if r["arm"] in required], required))


def expired(*_):
    raise TimeoutError("cell deadline")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--preset", choices=("smoke", "full"), default="smoke")
    parser.add_argument("--suite", choices=SUITES, action="append")
    parser.add_argument("--arm", choices=ARMS, action="append")
    parser.add_argument("--workload", action="append", choices=sum(SUITES.values(), ()))
    parser.add_argument("--clients", type=int, action="append")
    parser.add_argument("--records", type=int, action="append")
    parser.add_argument("--rep", type=int, action="append")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--ops", type=int)
    parser.add_argument("--timeout", type=int, default=600)
    parser.add_argument("--plan", action="store_true")
    parser.add_argument("--sha")
    for name in ("fdw", "bin", "prefix", "out", "work-dir"):
        parser.add_argument("--"+name, type=Path)
    args = parser.parse_args()
    if args.ops is None:
        args.ops = 200 if args.preset == "smoke" else 100000
    if args.timeout <= 0 or args.ops <= 0 or args.seed < 0 or not __debug__:
        parser.error("positive timeout, ops, nonnegative seed and Python assertions required")
    cells = [c for c in plan(args.preset, args.suite or SUITES, args.arm or ARMS)
             if all(not getattr(args,k) or getattr(c,k) in getattr(args,k)
                    for k in ("workload","records","clients","rep"))]
    if not cells or len(set(cells)) != len(cells):
        parser.error("empty or duplicated selection")
    if args.plan:
        for c in cells:
            print(json.dumps(dict(**c._asdict(), unsupported=unsupported(c))))
        return 0
    if not all([args.fdw, args.bin, args.prefix, args.sha, args.out]):
        parser.error("provide --fdw --bin --prefix --sha --out")
    if (args.bin / "pg17").is_symlink() or not (args.bin / "pg17").samefile(args.prefix):
        parser.error("--prefix must point to the build's own bin/pg17")
    args.pg_bindir = args.prefix.resolve() / "usr/lib/postgresql/17/bin"
    args.pg_sharedir = args.prefix.resolve() / "usr/share/postgresql/17"
    if args.work_dir:
        args.work_dir = args.work_dir.resolve(strict=True)
    args.bin, args.out = args.bin.resolve(), args.out.resolve()
    args.out.mkdir(mode=0o700)
    sys.dont_write_bytecode = True
    f = harness(args)
    metadata = manifest(args, f)
    metadata["cells"] = [c._asdict() for c in cells]
    (args.out / "manifest.json").write_text(json.dumps(metadata, indent=2))
    signal.signal(signal.SIGALRM, expired)
    f.install_run_signal_handlers()
    failed = False
    summary = []
    with (args.out / "results.jsonl").open("x") as results:
        for index, c in enumerate(cells):
            record = isolated(args, f, c, args.out / str(index))
            print(json.dumps(record, allow_nan=False), file=results, flush=True)
            print(index, c, record["status"], record.get("qps"), flush=True)
            summary.append({k: v for k, v in record.items() if k != "raw"})
            failed |= record["status"] == "failed"
            if record.get("cleanup_complete") is False:
                print("uncertain service cleanup, stopping matrix", file=sys.stderr)
                break
    groups_out = list(groups(summary))
    (args.out / "coverage.json").write_text(json.dumps(groups_out, indent=2))
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
