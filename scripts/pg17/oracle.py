"""Compare explicit ordered statement sessions on disposable PostgreSQL endpoints."""
import argparse
from collections import Counter
from dataclasses import dataclass
from datetime import date, time
from decimal import Decimal
import json
import os
from pathlib import Path
import secrets
import signal
from contextlib import contextmanager
import sys


@dataclass(frozen=True)
class Case:
    name: str
    sql: str
    expected: str | None = None
    ordered: bool = True


def cases():
    return {
        "crud": [
            Case("create", "CREATE TABLE people (id integer PRIMARY KEY, name text)"),
            Case("insert", "INSERT INTO people VALUES (1,'Ada'),(2,NULL),(3,'')"),
            Case("unordered", "SELECT id,name FROM people", ordered=False),
            Case("order", "SELECT name FROM people ORDER BY id DESC"),
            Case("update", "UPDATE people SET name='Grace' WHERE id=1 RETURNING id,name"),
            Case("upsert", "INSERT INTO people VALUES (1,'Ada') ON CONFLICT (id) DO UPDATE SET name=excluded.name RETURNING name"),
            Case("duplicate", "INSERT INTO people VALUES (1,NULL)", "23505"),
            Case("join", "SELECT a.id,b.name FROM people a LEFT JOIN people b ON a.id=b.id ORDER BY a.id"),
            Case("delete", "DELETE FROM people WHERE id>1"),
            Case("readback", "SELECT id,name FROM people ORDER BY id"),
        ],
        "tx": [
            Case("tx_create", "CREATE TABLE ledger (id integer PRIMARY KEY)"),
            Case("begin", "BEGIN"),
            Case("tx_write", "INSERT INTO ledger VALUES (1)"),
            Case("savepoint", "SAVEPOINT s"),
            Case("tx_fail", "INSERT INTO ledger VALUES (1)", "23505"),
            Case("aborted", "SELECT 42", "25P02"),
            Case("recover", "ROLLBACK TO SAVEPOINT s"),
            Case("in_tx", "SELECT id FROM ledger"),
            Case("release", "RELEASE SAVEPOINT s"),
            Case("rollback", "ROLLBACK"),
            Case("rolled_back", "SELECT id FROM ledger"),
        ],
        "isolation": [
            Case("default_level", "SHOW default_transaction_isolation"),
            Case("tx_begin", "BEGIN"),
            Case("level", "SHOW transaction_isolation"),
            Case("end_tx", "COMMIT"),
        ],
        "json": [
            Case("json_field", """SELECT '{"count":2}'::jsonb ->> 'count'"""),
            Case("json_missing", """SELECT '{"count":2}'::jsonb ->> 'other'"""),
            Case("json_null", """SELECT '{"n":null}'::json ->> 'n'"""),
        ],
        "record": [
            Case("record_type", "CREATE TABLE items (n integer, value text)"),
            Case("populate", """SELECT * FROM jsonb_populate_record(NULL::items, '{"n":7}')"""),
            Case("populate_set", """SELECT * FROM json_populate_recordset(NULL::items, '[{"n":2},{"n":1}]') ORDER BY n"""),
        ],
        "arrays": [
            Case("array_nulls", "SELECT array_to_string('{1,NULL,2}'::int[], ',', 'x')"),
            Case("array_empty", "SELECT array_to_string('{}'::text[], ',')"),
            Case("array_bad", "SELECT '{abc}'::integer[]", "22P02"),
        ],
        "view": [
            Case("create_view", "CREATE VIEW v AS SELECT 1 AS n"),
            Case("definition", "SELECT pg_get_viewdef('v'::text, true)"),
            Case("view_read", "SELECT n FROM v"),
        ],
        "errors": [
            Case("missing_relation", "SELECT * FROM pg17_no_such_relation", "42P01"),
            Case("division", "SELECT 1/0", "22012"),
            Case("bad_cast", "SELECT 'bad'::integer", "22P02"),
            Case("after_errors", "SELECT NULL::text, ''::text, TRUE, 42"),
        ],
    }


def freeze(value):
    """Keep value kind even where Python equates bool, int and decimal."""
    if value is None:
        return None
    kind = type(value).__name__
    if isinstance(value, (bytes, memoryview)):
        return ["bytes", bytes(value).hex()]
    if isinstance(value, (date, time)):
        return [kind, value.isoformat()]
    if isinstance(value, dict):
        return [kind, {key: freeze(v) for key, v in sorted(value.items())}]
    if isinstance(value, (list, tuple)):
        return [kind, [freeze(v) for v in value]]
    if isinstance(value, (Decimal, float)):
        return [kind, str(value)]
    return [kind, value]


def compare(ref, got, ordered=True):
    diffs = [field for field in ("types", "affected", "state", "error") if ref[field] != got[field]]
    left, right = ref["rows"], got["rows"]
    if not ordered:
        left, right = (sorted(rows, key=json.dumps) for rows in (left, right))
    if left != right:
        diffs.append("rows")
    return diffs


def summary(results):
    counts = Counter(r["status"] for r in results)
    return {"counts": counts, "total": len(results), "passed": bool(results) and counts["match"] == len(results)}


def observe(conn, sql):
    import psycopg
    out = dict(rows=[], types=[], affected=-1, error=None)
    try:
        with conn.execute(sql) as cur:
            if cur.description:
                out["types"] = [col.type_code for col in cur.description]
                out["rows"] = [[freeze(v) for v in row] for row in cur]
            out["affected"] = cur.rowcount
    except psycopg.Error as exc:
        if not exc.sqlstate:
            raise
        out["error"] = exc.sqlstate
    out["state"] = conn.info.transaction_status.name
    return out


def evaluate(case, ref, got):
    diffs = compare(ref, got, case.ordered)
    if "57014" in (got["error"], ref["error"]):
        status = "timeout"
    elif ref["error"] != case.expected:
        status = "invalid-control"
    elif got["error"] == "0A000" and diffs:
        status = "unsupported"
    elif diffs:
        status = "mismatch"
    else:
        status = "match"
    return dict(status=status, diff=diffs, reference=ref, candidate=got)


@contextmanager
def deadline(seconds):
    def expired(*_):
        raise TimeoutError("session deadline reached")

    handler = signal.signal(signal.SIGALRM, expired)
    try:
        signal.alarm(seconds)
        yield
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, handler)


def session(dsn, group, report, side, observed=None):
    import psycopg
    schema = "oracle_" + secrets.token_hex(10)
    if observed is None:
        observed = []
    with psycopg.connect(dsn, autocommit=True, connect_timeout=5, prepare_threshold=None) as conn:
        report["versions"][side] = conn.info.server_version
        if side == "reference" and conn.info.server_version // 10000 != 17:
            raise ValueError("PG17 reference required")
        conn.execute("CREATE SCHEMA " + schema)
        try:
            conn.execute("SET search_path TO " + schema)
            if conn.execute("SHOW search_path").fetchone() != (schema,):
                raise ValueError("schema isolation failed")
            for case in group:
                observed.append(observe(conn, case.sql))
        except TimeoutError:
            # SIGALRM has fired. Never issue cleanup SQL on a stalled channel.
            conn.close()
            raise
        finally:
            if not conn.closed:
                if conn.info.transaction_status.name != "IDLE":
                    conn.execute("ROLLBACK")
                conn.execute("SET search_path TO public")
                conn.execute("DROP SCHEMA " + schema + " CASCADE")
    return observed


def run(report, ref_dsn, candidate_dsn, inject):
    if inject:
        report["calibration"] = "injection-failed"
    for name, group in cases().items():
        refs, got = [], []
        failure = None
        try:
            side = "reference"
            with deadline(30):
                refs = session(ref_dsn, group, report, side, refs)
            side = "candidate"
            with deadline(30):
                got = session(candidate_dsn, group, report, side, got)
        except Exception as exc:
            # A cleanup failure can occur after every comparison is available.
            completed = len(refs if side == "reference" else got)
            failure = dict(group=name, side=side, completed=completed,
                           stage="cleanup" if completed == len(group) else "session",
                           status="timeout" if isinstance(exc, TimeoutError) else "setup",
                           exception=type(exc).__name__, sqlstate=getattr(exc, "sqlstate", None))
            report.setdefault("failures", []).append(failure)
        cascade = False
        for index, case in enumerate(group):
            if index >= min(len(refs), len(got)):
                report["results"].append(dict(failure, name=case.name, sql=case.sql,
                                               reference=refs[index] if index < len(refs) else None,
                                               candidate=None))
                continue
            ref, candidate = refs[index], got[index]
            if inject and case.name == "order":
                rows = candidate["rows"]
                if not cascade and rows and rows[0] and not candidate["error"] and not compare(ref, candidate):
                    candidate = dict(candidate, rows=[[freeze("injected"), *rows[0][1:]], *rows[1:]])
                    report["calibration"] = "injected"
            result = evaluate(case, ref, candidate)
            if cascade and result["status"] not in ("invalid-control", "timeout"):
                result["status"] = "cascade"
            report["results"].append(dict(group=name, name=case.name, sql=case.sql, **result))
            prerequisite = case.sql.startswith(("CREATE", "INSERT", "BEGIN", "UPDATE", "DELETE"))
            if candidate["state"] != ref["state"] or (prerequisite and (
                    candidate["error"] != ref["error"] or candidate["affected"] != ref["affected"])):
                cascade = True
    report.update(summary(report["results"]))
    if inject or report.get("failures"):
        report["passed"] = False


def main():
    import psycopg
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--candidate-id", required=True)
    parser.add_argument("--inject-mismatch", action="store_true")
    args = parser.parse_args()
    report = dict(versions={"psycopg": psycopg.__version__}, results=[], candidate_id=args.candidate_id,
                  injected=args.inject_mismatch)
    if args.out.exists():
        parser.error("choose a fresh output path")
    run(report, os.environ["REFERENCE_DSN"], os.environ["CANDIDATE_DSN"], args.inject_mismatch)
    with args.out.open("x") as out:
        json.dump(report, out, indent=2)
        out.write("\n")
    print(json.dumps({k: report[k] for k in ("counts", "total", "passed", "calibration") if k in report}))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
