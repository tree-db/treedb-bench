"""Python probes for the PostgreSQL client matrix. See run.py."""
import asyncio
import json
import os
import sys

stage = "setup"
dsn = os.environ["PROBE_DSN"]
table = os.environ["PROBE_TABLE"]
ddl = f"CREATE TABLE {table} (id integer PRIMARY KEY, label text NOT NULL)"
inspect = f"SELECT column_name FROM information_schema.columns WHERE table_name='{table}' ORDER BY ordinal_position"
insert = f"INSERT INTO {table} VALUES (1,'initial')"
upsert = f"INSERT INTO {table} VALUES (1, %s) ON CONFLICT (id) DO UPDATE SET label=excluded.label RETURNING label"
select = f"SELECT label FROM {table} WHERE id=1"


class InjectedMismatch(ValueError):
    pass


def check(value, expected):
    if value != expected:
        raise ValueError("unexpected value")


def check_rows(values, expected, inject=False):
    # Exercise the same equality check for positive and negative controls.
    try:
        check(values, [("wrong" if inject else expected,)])
    except ValueError as err:
        if inject and values == [(expected,)]:
            raise InjectedMismatch() from err
        raise


def statements():
    yield "begin", "BEGIN", None
    yield "savepoint", "SAVEPOINT s", None
    yield "update", f"UPDATE {table} SET label='temporary' WHERE id=1 RETURNING label", "temporary"
    yield "before_restore", select, "temporary"
    yield "restore", "ROLLBACK TO SAVEPOINT s", None
    yield "check", select, "committed"
    yield "update_before_rollback", f"UPDATE {table} SET label='uncommitted' WHERE id=1 RETURNING label", "uncommitted"
    yield "before_rollback", select, "uncommitted"
    yield "rollback", "ROLLBACK", None
    yield "readback", select, "committed"


def failure_sql(client, step, error):
    if client == "sqlalchemy":
        generated = getattr(error, "statement", None)
        if generated:
            return generated.strip()
        if step in ("migrate", "introspect"):
            return None
    bind = {"asyncpg": "$1", "sqlalchemy": ":value"}.get(client, "%s")
    queries = dict(migrate=ddl, introspect=inspect, insert=insert, upsert=upsert.replace("%s", bind))
    queries.update((name, sql) for name, sql, _ in statements())
    return queries.get(step)


def psycopg_probe():
    global stage
    import psycopg
    stage = "connect"
    with psycopg.connect(dsn, connect_timeout=5, autocommit=True) as conn:
        stage = "migrate"
        conn.execute(ddl)
        stage = "introspect"
        check(conn.execute(inspect).fetchall(), [("id",), ("label",)])
        stage = "insert"
        conn.execute(insert)
        stage = "upsert"
        check(conn.execute(upsert, ("committed",), prepare=True).fetchall(), [("committed",)])
        for stage, sql, expected in statements():
            cur = conn.execute(sql)
            if expected is not None:
                check_rows(cur.fetchall(), expected, stage == "readback" and os.environ["INJECT"] == "1")


async def asyncpg_probe():
    global stage
    import asyncpg
    stage = "connect"
    conn = await asyncpg.connect(dsn, timeout=5, command_timeout=5)
    try:
        stage = "migrate"
        await conn.execute(ddl)
        stage = "introspect"
        check([row[0] for row in await conn.fetch(inspect)], ["id", "label"])
        stage = "insert"
        await conn.execute(insert)
        stage = "upsert"
        stmt = await conn.prepare(upsert.replace("%s", "$1"))
        check_rows([tuple(row) for row in await stmt.fetch("committed")], "committed")
        for stage, sql, expected in statements():
            if expected is None:
                await conn.execute(sql)
            else:
                check_rows([tuple(row) for row in await conn.fetch(sql)], expected)
    except BaseException:
        try:
            await conn.close(timeout=5)
        except Exception:
            pass  # Preserve the first failing stage and its SQLSTATE.
        raise
    else:
        stage = "close"
        await conn.close(timeout=5)
        stage = "readback"


def sqlalchemy_probe():
    global stage
    import sqlalchemy as sa
    from alembic.migration import MigrationContext
    from alembic.operations import Operations
    stage = "connect"
    engine = sa.create_engine(sa.engine.make_url(dsn).set(drivername="postgresql+psycopg"),
                              connect_args={"prepare_threshold": 0}, isolation_level="AUTOCOMMIT")
    try:
        with engine.connect() as conn:
            stage = "migrate"
            ops = Operations(MigrationContext.configure(conn))
            ops.create_table(table, sa.Column("id", sa.Integer, primary_key=True, autoincrement=False),
                             sa.Column("label", sa.Text, nullable=False))
            stage = "introspect"
            check([c["name"] for c in sa.inspect(conn).get_columns(table)], ["id", "label"])
            stage = "insert"
            conn.exec_driver_sql(insert)
            stage = "upsert"
            check(conn.execute(sa.text(upsert.replace("%s", ":value")), {"value": "committed"}).scalar_one(),
                  "committed")
            for stage, sql, expected in statements():
                res = conn.exec_driver_sql(sql)
                if expected is not None:
                    check(res.scalar_one(), expected)
    finally:
        engine.dispose()


if __name__ == "__main__":
    try:
        if sys.argv[1] == "asyncpg":
            asyncio.run(asyncpg_probe())
        elif sys.argv[1] == "sqlalchemy":
            sqlalchemy_probe()
        else:
            psycopg_probe()
        print(json.dumps(dict(status="passed", stage=stage, value="committed")))
    except Exception as exc:
        error = getattr(exc, "orig", exc)
        statement = failure_sql(sys.argv[1], stage, exc)
        print(json.dumps(dict(status="failed", stage=stage, sqlstate=getattr(error, "sqlstate", None),
                              statement=statement, reason="injected" if isinstance(exc, InjectedMismatch) else None)))
        sys.exit(1)
