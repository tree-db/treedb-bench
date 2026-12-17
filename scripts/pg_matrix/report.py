"""Validate complete repetition groups and compare two captures without dropping failed cells."""
import argparse
from collections import Counter
import json
import math
import re
from pathlib import Path
import statistics
import sys

from run import ARMS, SUITES, Cell, comparable, plan, sql_operations, unsupported, ycsb_disk


def identity(m):
    # lscpu includes dynamic clock readings and should remain in the manifest only.
    return tuple(m.get(k) for k in ("benchmark", "integrations", "host", "kernel", "ram",
                                    "postgres", "pgbench", "seed", "settings"))


def check_client_identity(row):
    """Cross-check the client response against the stored result before aggregation."""
    raw = row["raw"]
    if (raw.get("status") != "passed" or raw.get("cleanup_error")
            or raw.get("durability") != row["profile"]
            or any(raw.get(k) != row[k] for k in ("engine_sha", "arm", "workload"))):
        raise ValueError("YCSB client identity or status differs from result")
    warmup_ops = max(row["clients"], row["planned"] // 10)
    expected = dict(records=row["records"], clients=row["clients"], seed=row["seed"],
                    ops=row["planned"], warmup_ops=warmup_ops, payload_bytes=128, scan_length=8, load_batch=2000)
    if any(raw.get("config", {}).get(k) != v for k, v in expected.items()):
        raise ValueError("YCSB client configuration differs from result")
    load_sample = raw.get("load", {})
    if (load_sample.get("errors") != 0 or load_sample.get("attempted_rows") != row["records"]
            or load_sample.get("acknowledged_rows") != row["records"]):
        raise ValueError("YCSB load did not acknowledge all records")
    for phase, count in (("warmup", warmup_ops), ("measurement", row["planned"])):
        part = raw.get(phase, {})
        if (part.get("errors") != 0 or part.get("timeouts") != 0
                or any(part.get(k) != count for k in ("planned", "attempted", "completed"))):
            raise ValueError(f"YCSB {phase} did not complete cleanly")
    verify = raw.get("verification", {})
    if (raw["warmup"].get("trace_checksum") != row["warmup_trace"] or verify.get("passed") is not True
            or verify.get("actual_rows", 0) < row["records"]
            or not verify.get("checked_rows") == verify.get("expected_rows") == verify["actual_rows"]
            or not verify.get("actual_checksum") == verify.get("expected_checksum") == row["checksum"]):
        raise ValueError("YCSB trace, row count or checksum differs from client verification")


def check_client_sample(row):
    """Recompute the rate and percentile buckets independently of pg_ycsb."""
    check_client_identity(row)
    raw = row["raw"]
    if ycsb_disk(raw) != row["disk_bytes_after_cell"]:
        raise ValueError("YCSB disk sample differs from client readback")
    sample = raw["measurement"]
    n, seconds = sample["completed"], sample["seconds"]
    if (n <= 0 or n != row["completed"] or not math.isfinite(seconds) or seconds <= 0
            or not math.isclose(n / seconds, row["qps"], rel_tol=1e-9)
            or sample["ops_per_second"] != row["qps"] or sample["trace_checksum"] != row["trace"]):
        raise ValueError("YCSB rate, count or trace differs from client readback")
    latency = sample["latency_ns"]
    bins = latency["log2_histogram"]
    if len(bins) != 64 or any(type(x) is not int or x < 0 for x in bins) or sum(bins) != n:
        raise ValueError("invalid YCSB latency histogram")
    for p in (50, 95, 99):
        count = 0
        for index, value in enumerate(bins):
            count += value
            if count * 100 >= n * p:
                if latency[f"p{p}"] != (1 << index) - 1:
                    raise ValueError("YCSB percentile disagrees with histogram")
                break


def load(folders):
    meta, cells, jobs = None, {}, {}
    for folder in folders:
        manifest = json.loads((folder / "manifest.json").read_text())
        if meta is None:
            meta = manifest
        elif identity(meta) != identity(manifest) or meta["engine_sha"] != manifest["engine_sha"]:
            raise ValueError("cannot pool different hosts, settings or revisions")
        elif meta.get("sha256") != manifest.get("sha256") or meta.get("binaries") != manifest.get("binaries"):
            raise ValueError("cannot pool different builds on one side")
        planned = [Cell(**row) for row in manifest["cells"]]
        if len(set(planned)) != len(planned):
            raise ValueError("duplicate planned cell")
        actual = []
        with (folder / "results.jsonl").open() as source:
            for line in source:
                r = json.loads(line)
                key = Cell(*(r[field] for field in Cell._fields))
                actual.append(key)
                if jobs.setdefault(key[:4], folder) != folder:
                    raise ValueError("cannot split one workload across jobs")
                if key in cells:
                    raise ValueError(f"duplicate cell {key}")
                if r["engine_sha"] != meta["engine_sha"]:
                    raise ValueError(f"engine mismatch in {key}")
                cells[key] = r
        if actual != planned:
            raise ValueError("results do not match the manifest in plan order")
        expected = [c for c in plan(manifest["settings"]["preset"], SUITES, ARMS)
                    if jobs.get(c[:4]) == folder]
        if actual != expected:
            raise ValueError("each job needs complete, rotated workload groups in plan order")
        for key in actual:
            r = cells[key]
            if r["status"] != "passed":
                continue
            ops = manifest["settings"]["ops"]
            if key.workload == "COPY":
                count = key.records
            elif key.suite == "ycsb":
                check_client_sample(r)
                count = ops
            else:
                if key.suite == "sql" and r["raw"].get("rep") != key.rep:
                    raise ValueError(f"SQL replay repetition mismatch in {key}")
                count = sql_operations(key.workload, key.clients, max(1, ops // key.clients))
            if r["planned"] != count or r["seed"] != (None if key.suite == "sql" else manifest["seed"]):
                raise ValueError(f"result configuration differs from manifest in {key}")
    if not cells:
        raise ValueError("no results")
    return meta, cells


def metrics(r):
    data = {name: r[name] for name in ("qps", "process_cpu_seconds", "max_child_rss_kib", "disk_bytes_after_cell")}
    latency = r.get("latency_us", r.get("batch_latency_us"))
    raw = r.get("raw", {})
    for p in ("50", "95", "99"):
        key = f"p{p}_us"
        if r["suite"] == "ycsb":
            data[key] = raw["measurement"]["latency_ns"]["p"+p] / 1000
        elif latency is not None:
            data[key] = latency[p]
        elif r["workload"] == "mixed_rw":
            for stream in ("read", "write"):
                data[stream+"_"+key] = raw[stream+"_"+key]
        else:
            data[key] = raw[key]
    if r["suite"] == "ycsb":
        data["load_seconds"] = raw["load"]["seconds"]
        data["conflicts"] = raw["measurement"]["conflicts"]
    if "load_seconds" in r:
        data["load_seconds"] = r["load_seconds"]
    if r["suite"] == "sql" and r["workload"] != "COPY":
        data["retries"] = raw["retries"]
    if not all(math.isfinite(x) and x >= 0 for x in data.values()):
        raise ValueError("invalid measurement")
    return data


def summary(samples):
    return dict(median=statistics.median(samples), low=min(samples), high=max(samples))


def stable_trials(rows):
    for r in rows:
        setting = {"postgres": "fsync+synchronous_commit+full_page_writes",
                   "pgwire-document": "durable"}.get(r["arm"], "command-wal-durable")
        if r.get("durability_setting") != setting:
            return False
    fields = ("engine_sha", "planned", "seed", "profile", "unit", "scale", "account_rows",
              "trace", "warmup_trace", "checksum")
    # SQL replay intentionally changes the update trace by repetition.
    # comparable checks all arms within a trial and paired checks both
    # engines for the same trial. YCSB uses a fixed trace for all trials.
    return all(len({r.get(k) for r in rows}) == 1 for k in fields
               if k != "trace" or rows[0]["suite"] != "sql")


def aggregate(cells):
    for group in sorted({key[:4] for key in cells}):
        expected = [a for a in ARMS if not unsupported(Cell(*group, 1, a))]
        entry = dict(zip(Cell._fields[:4], group), qualified=False, required=expected)
        trials = [[cells.get(Cell(*group, rep, arm)) for arm in expected] for rep in (1, 2, 3)]
        if not expected or any(None in trial or not comparable(trial, expected) for trial in trials):
            yield entry
            continue
        rows = [r for trial in trials for r in trial]
        if not stable_trials(rows):
            yield entry
            continue
        arms = {}
        for arm in expected:
            samples = [metrics(cells[Cell(*group, rep, arm)]) for rep in (1, 2, 3)]
            arms[arm] = {k:summary([s[k] for s in samples]) for k in samples[0]}
        yield dict(entry, qualified=True, arms=arms)


def paired(before, after):
    a, left = before
    b, right = after
    if identity(a) != identity(b) or a["engine_sha"] == b["engine_sha"]:
        raise ValueError("two distinct engines on one identical harness, configuration and host required")
    if left.keys() != right.keys():
        raise ValueError("before/after cell sets differ")
    for x, y in zip(aggregate(left), aggregate(right), strict=True):
        if x["qualified"] and y["qualified"]:
            group = tuple(x[k] for k in Cell._fields[:4])
            same = ("seed", "planned", "trace", "warmup_trace", "checksum", "unit", "scale", "account_rows",
                    "durability_setting")
            matched = all(left[key].get(f) == right[key].get(f) for f in same
                          for key in (Cell(*group, rep, arm) for rep in (1, 2, 3) for arm in x["required"]))
            if matched:
                arms = {}
                for arm in x["required"]:
                    first, last = x["arms"][arm], y["arms"][arm]
                    arms[arm] = dict(before=first, after=last, qps_ratio=last["qps"]["median"]/first["qps"]["median"])
                yield dict(x, arms=arms)
                continue
        yield dict({k:v for k,v in x.items() if k != "arms"}, qualified=False)


def has_build_evidence(meta):
    hashes = meta.get("sha256", {})
    programs = {"treedb-native-server", "treedb-pgwire", "pg_ycsb", "owner", "native-sql-bench"}
    extension = {"usr/lib/postgresql/17/lib/treedb_ipc.so", "usr/share/postgresql/17/extension/treedb_ipc.control",
                 "usr/share/postgresql/17/extension/treedb_ipc--0.1.sql"}
    return (set(hashes) == programs | extension
            and all(re.fullmatch("[0-9a-f]{64}", value) for value in hashes.values())
            and all(meta.get("binaries", {}).get(name, {}).get("build_id") ==
                    f"treedb-engine-{meta['engine_sha']}/{name}" for name in programs))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before", nargs="+", type=Path, required=True)
    parser.add_argument("--after", nargs="+", type=Path, required=True)
    args = parser.parse_args()
    base, final = load(args.before), load(args.after)
    rows = list(paired(base, final))
    expected = set(plan("full", SUITES, ARMS))
    complete = (base[0]["settings"]["preset"] == "full" and base[0]["settings"]["ops"] == 100000
                and all(has_build_evidence(m) for m, _ in (base, final))
                and expected == set(base[1])
                and all(r["qualified"] or not r["required"] for r in rows)
                and all(r["status"] == ("unsupported" if unsupported(k) else "passed")
                        for _, cells in (base,final) for k,r in cells.items()))
    report = dict(complete=complete, groups=rows, missing_cells=len(expected - set(base[1])))
    for name, (meta, cells) in zip(("before","after"), (base,final)):
        report[name] = dict(engine_sha=meta["engine_sha"], build_verified=has_build_evidence(meta),
                            counts=Counter(r["status"] for r in cells.values()),
                            exclusions=[dict(**k._asdict(), status=r["status"], reason=r.get("reason",r.get("exception")))
                                        for k,r in cells.items() if r["status"] != "passed"])
    json.dump(report, sys.stdout, allow_nan=False, indent=2)
    print()
    return int(not complete)


if __name__ == "__main__":
    sys.exit(main())
