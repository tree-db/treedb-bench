"use strict";
const assert = require("node:assert/strict");
const table = process.env.PROBE_TABLE;
const dsn = process.env.PROBE_DSN;
let stage = "setup";

async function run(db) {
  stage = "migrate";
  await db.exec(`CREATE TABLE ${table} (id integer PRIMARY KEY, label text NOT NULL)`);
  stage = "introspect";
  const columns = await db.rows(`SELECT column_name FROM information_schema.columns WHERE table_name='${table}' ORDER BY ordinal_position`);
  assert.deepEqual(columns.map(row => row.column_name), ["id", "label"]);
  stage = "insert";
  await db.exec(`INSERT INTO ${table} VALUES (1,'initial')`);
  stage = "upsert";
  assert.equal((await db.upsert("committed"))[0].label, "committed");
  const select = `SELECT label FROM ${table} WHERE id=1`;
  stage = "begin";
  const rollback = new Error("expected rollback");
  try {
    await db.tx(async tx => {
      stage = "savepoint";
      await tx.exec("SAVEPOINT s");
      stage = "update";
      assert.equal((await tx.rows(`UPDATE ${table} SET label='temporary' WHERE id=1 RETURNING label`))[0].label, "temporary");
      stage = "before_restore";
      assert.deepEqual((await tx.rows(select)).map(row => row.label), ["temporary"]);
      stage = "restore";
      await tx.exec("ROLLBACK TO SAVEPOINT s");
      stage = "check";
      assert.equal((await tx.rows(select))[0].label, "committed");
      stage = "update_before_rollback";
      const changed = await tx.rows(`UPDATE ${table} SET label='uncommitted' WHERE id=1 RETURNING label`);
      assert.deepEqual(changed.map(row => row.label), ["uncommitted"]);
      assert.deepEqual((await tx.rows(select)).map(row => row.label), ["uncommitted"]);
      stage = "rollback";
      throw rollback;
    });
    throw new Error("rollback missing");
  } catch (error) {
    if (error !== rollback) throw error;
  }
  stage = "readback";
  assert.equal((await db.rows(select))[0].label, "committed");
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

module.exports = { run };
if (require.main === module) (process.argv[2] === "drizzle" ? drizzle() : prisma()).then(
  () => console.log(JSON.stringify({ status: "passed", stage, value: "committed" })),
  e => {
    console.log(JSON.stringify({ status: "failed", stage, sqlstate: e.meta?.code || e.cause?.code || (e.severity && e.code) }));
    process.exitCode = 1;
  },
);
