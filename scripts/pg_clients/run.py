"""Exercise actual database clients on private PG17 and TreeDB instances."""
import argparse
import json
import importlib.metadata
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys

HERE = Path(__file__).resolve().parent
CLIENTS = ("psycopg", "asyncpg", "sqlalchemy", "pgx", "gorm", "prisma", "drizzle")
STAGES = ("setup", "connect", "migrate", "introspect", "insert", "upsert", "begin",
          "savepoint", "update", "before_restore", "before_rollback", "restore", "check", "update_before_rollback", "rollback", "readback", "close")


def parse(stdout, code):
    # Whitelist fields. Driver diagnostics can echo DSNs.
    try:
        obj = json.loads(stdout)
    except ValueError:
        return {"status": "setup"}
    if not isinstance(obj, dict) or obj.get("stage") not in STAGES:
        return {"status": "setup"}
    stage = obj["stage"]
    if code == 0 and stage == "readback" and obj.get("status") == "passed" and obj.get("value") == "committed":
        return dict(status="passed", stage=stage, value="committed")
    if code == 1 and obj.get("status") == "failed":
        state = obj.get("sqlstate") or ""
        state = state if re.fullmatch("[A-Z0-9]{5}", str(state)) else None
        status = "setup" if stage == "setup" else "unsupported" if state == "0A000" else "failed"
        result = dict(status=status, stage=stage, sqlstate=state)
        if obj.get("reason") == "injected":
            result["reason"] = "injected"
        return result
    return {"status": "setup"}


def probe(client, dsn, inject=False):
    import psycopg
    table = "fixture_" + secrets.token_hex(10)
    if client in ("pgx", "gorm"):
        cmd = [str(HERE / "go/probe"), client]
    elif client in ("prisma", "drizzle"):
        cmd = ["node", "node/probe.js", client]
    else:
        cmd = [sys.executable, "probe.py", client]
    env = dict(os.environ, PROBE_DSN=dsn, PROBE_TABLE=table, INJECT=str(int(inject)))
    for key in ("REFERENCE_DSN", "CANDIDATE_DSN"):
        env.pop(key, None)
    try:
        child = subprocess.run(cmd, cwd=HERE, env=env, timeout=45, capture_output=True, text=True)
        result = parse(child.stdout, child.returncode)
        if result["status"] in ("failed", "unsupported") and not inject:
            stmt = json.loads(child.stdout).get("statement")
            if isinstance(stmt, str) and re.match(r"^(SELECT|CREATE|UPDATE|INSERT|BEGIN|SAVEPOINT|ROLLBACK)\b", stmt) and "://" not in stmt and dsn not in stmt:
                result["statement"] = stmt.replace(table, "fixture")
    except subprocess.TimeoutExpired:
        result = dict(status="timeout")
    except OSError:
        result = dict(status="setup")
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=5) as conn:
            conn.execute("DROP TABLE IF EXISTS " + table)
    except psycopg.Error as exc:
        result = dict(status="cleanup", sqlstate=exc.sqlstate, observation=result)
    return result


def calibrated(negative):
    return negative == dict(status="failed", stage="readback", sqlstate=None, reason="injected")


def pair(client, reference, target):
    control = probe(client, reference)
    candidate = probe(client, target) if control["status"] == "passed" else {"status": "blocked"}
    return dict(reference=control, candidate=candidate)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--engine-sha", required=True)
    parser.add_argument("--client", action="append", choices=CLIENTS)
    args = parser.parse_args()
    if not re.fullmatch("[a-f0-9]{40}", args.engine_sha):
        parser.error("use a full commit ID")
    import psycopg
    ref, target = os.environ["REFERENCE_DSN"], os.environ["CANDIDATE_DSN"]
    with psycopg.connect(ref, connect_timeout=5) as conn:
        version = conn.info.server_version
        if version // 10000 != 17:
            parser.error("use PostgreSQL 17 as reference")
    with args.out.open("x") as f:
        negative = probe("psycopg", ref, inject=True)
        valid = calibrated(negative)
        matrix = {c: pair(c, ref, target) for c in args.client or CLIENTS} if valid else {}
        versions = {k: importlib.metadata.version(k) for k in ("psycopg", "asyncpg", "SQLAlchemy", "alembic")}
        for pkg in ("@prisma/client", "drizzle-orm", "pg"):
            manifest = HERE / "node/node_modules" / pkg / "package.json"
            if manifest.exists():
                versions[pkg] = json.loads(manifest.read_text())["version"]
        if (HERE / "go/probe").is_file():
            build = subprocess.run(["go", "version", "-m", HERE / "go/probe"], text=True,
                                   capture_output=True, check=True, timeout=10)
            for dep in build.stdout.splitlines():
                fields = dep.split()
                if fields and fields[0] == "dep" and fields[1].startswith(("gorm.io/", "github.com/jackc/pgx/")):
                    versions[fields[1]] = fields[2]
        report = dict(reference_version=version, engine_sha=args.engine_sha, negative=negative,
                      clients=matrix, versions=versions)
        json.dump(report, f, indent=2)
        f.write("\n")
    return 0 if valid and all(p["candidate"]["status"] == "passed" for p in matrix.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
