"use strict";
const assert = require("node:assert/strict");
const table = process.env.PROBE_TABLE;
const dsn = process.env.PROBE_DSN;
let stage = "setup";

let statement;
function mark(step, sql) {
  stage = step;
  statement = sql;
  return sql;
}

async function run(db) {
  await db.exec(mark("migrate", `CREATE TABLE ${table} (id integer PRIMARY KEY, label text NOT NULL)`));
  const columns = await db.rows(mark("introspect", `SELECT column_name FROM information_schema.columns WHERE table_name='${table}' ORDER BY ordinal_position`));
  assert.deepEqual(columns.map(row => row.column_name), ["id", "label"]);
  await db.exec(mark("insert", `INSERT INTO ${table} VALUES (1,'initial')`));
  mark("upsert", `INSERT INTO ${db.quoted ? '"' + table + '"' : table} VALUES (1,$1) ON CONFLICT (id) DO UPDATE SET label=excluded.label RETURNING label`);
  assert.deepEqual((await db.upsert("committed")).map(row => row.label), ["committed"]);
  const select = `SELECT label FROM ${table} WHERE id=1`;
  mark("begin", "BEGIN");
  const rollback = new Error("expected rollback");
  try {
    await db.tx(async tx => {
      await tx.exec(mark("savepoint", "SAVEPOINT s"));
      assert.deepEqual((await tx.rows(mark("update", `UPDATE ${table} SET label='temporary' WHERE id=1 RETURNING label`))).map(row => row.label), ["temporary"]);
      assert.deepEqual((await tx.rows(mark("before_restore", select))).map(row => row.label), ["temporary"]);
      await tx.exec(mark("restore", "ROLLBACK TO SAVEPOINT s"));
      assert.deepEqual((await tx.rows(mark("check", select))).map(row => row.label), ["committed"]);
      const changed = await tx.rows(mark("update_before_rollback", `UPDATE ${table} SET label='uncommitted' WHERE id=1 RETURNING label`));
      assert.deepEqual(changed.map(row => row.label), ["uncommitted"]);
      assert.deepEqual((await tx.rows(mark("before_rollback", select))).map(row => row.label), ["uncommitted"]);
      mark("rollback", "ROLLBACK");
      throw rollback;
    });
    throw new Error("rollback missing");
  } catch (error) {
    if (error !== rollback) throw error;
  }
  assert.deepEqual((await db.rows(mark("readback", select))).map(row => row.label), ["committed"]);
}

async function prisma() {
  const { PrismaClient } = require("@prisma/client");
  const client = new PrismaClient({ log: [] });
  const wrap = c => ({
    exec: sql => c.$executeRawUnsafe(sql),
    rows: sql => c.$queryRawUnsafe(sql),
    upsert: value => c.$queryRawUnsafe(
      `INSERT INTO ${table} VALUES (1,$1) ON CONFLICT (id) DO UPDATE SET label=excluded.label RETURNING label`, value),
    tx: cb => c.$transaction(tx => cb(wrap(tx))),
  });
  stage = "connect";
  try {
    await client.$connect();
    await run(wrap(client));
  } finally {
    await client.$disconnect();
  }
}

async function drizzle() {
  const { Client } = require("pg");
  const { drizzle } = require("drizzle-orm/node-postgres");
  const { sql } = require("drizzle-orm");
  const client = new Client({ connectionString: dsn, connectionTimeoutMillis: 5000 });
  const wrap = c => ({
    quoted: true,
    exec: text => c.execute(sql.raw(text)),
    rows: async text => (await c.execute(sql.raw(text))).rows,
    upsert: async value => (await c.execute(
      sql`INSERT INTO ${sql.identifier(table)} VALUES (1,${value}) ON CONFLICT (id) DO UPDATE SET label=excluded.label RETURNING label`)).rows,
    tx: cb => c.transaction(tx => cb(wrap(tx))),
  });
  stage = "connect";
  try {
    await client.connect();
    await run(wrap(drizzle(client)));
  } finally {
    await client.end();
  }
}

module.exports = { run, observation: () => ({ stage, statement }) };
if (require.main === module) (process.argv[2] === "drizzle" ? drizzle() : prisma()).then(
  () => console.log(JSON.stringify({ status: "passed", stage, value: "committed" })),
  e => {
    console.log(JSON.stringify({ status: "failed", stage, statement, sqlstate: e.meta?.code || e.cause?.code || (e.severity && e.code) }));
    process.exitCode = 1;
  },
);
