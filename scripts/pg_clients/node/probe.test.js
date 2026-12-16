"use strict";
const { test } = require("node:test");
const assert = require("node:assert/strict");
const { run, observation } = require("./probe");

const fake = (changed, applied = true, temporary = true) => ({
  label: "committed",
  async exec(sql) { if (sql.startsWith("ROLLBACK TO")) this.label = "committed"; },
  async tx(callback) { try { await callback(this); } finally { this.label = "committed"; } },
  upsert: async () => [{ label: "committed" }],
  async rows(sql) {
    if (sql.includes("information_schema")) return [{ column_name: "id" }, { column_name: "label" }];
    if (sql.includes("'temporary'")) { if (temporary) this.label = "temporary"; return [{ label: "temporary" }]; }
    if (sql.includes("'uncommitted'")) { if (applied) this.label = "uncommitted"; return changed; }
    return [{ label: this.label }];
  },
});

test("prove a change before testing outer rollback", async () => {
  await run(fake([{ label: "uncommitted" }]));
  await assert.rejects(run(fake([{ label: "uncommitted" }], false)), { code: "ERR_ASSERTION" });
  await assert.rejects(run(fake([{ label: "uncommitted" }], true, false)), { code: "ERR_ASSERTION" });
  assert.equal(observation().stage, "before_restore");
  assert.match(observation().statement, /^SELECT label FROM /);
  for (const rows of [[], [{ label: "committed" }], [{ label: "uncommitted" }, { label: "uncommitted" }]]) {
    await assert.rejects(run(fake(rows)), { code: "ERR_ASSERTION" });
  }
});

test("reject duplicate rows after rollback", async () => {
  const db = fake([{ label: "uncommitted" }]);
  const tx = db.tx.bind(db);
  db.tx = async callback => {
    try { await tx(callback); } finally {
      db.rows = async () => [{ label: "committed" }, { label: "uncommitted" }];
    }
  };
  await assert.rejects(run(db), { code: "ERR_ASSERTION" });
  assert.equal(observation().stage, "readback");
});
