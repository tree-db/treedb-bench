"use strict";
const { test } = require("node:test");
const assert = require("node:assert/strict");
const { run } = require("./probe");

const fake = (changed, applied = true) => ({
  label: "committed",
  exec: async () => {},
  async tx(callback) { try { await callback(this); } finally { this.label = "committed"; } },
  upsert: async () => [{ label: "committed" }],
  async rows(sql) {
    if (sql.includes("information_schema")) return [{ column_name: "id" }, { column_name: "label" }];
    if (sql.includes("'temporary'")) return [{ label: "temporary" }];
    if (sql.includes("'uncommitted'")) { if (applied) this.label = "uncommitted"; return changed; }
    return [{ label: this.label }];
  },
});

test("prove a change before testing outer rollback", async () => {
  await run(fake([{ label: "uncommitted" }]));
  await assert.rejects(run(fake([{ label: "uncommitted" }], false)), { code: "ERR_ASSERTION" });
  for (const rows of [[], [{ label: "committed" }], [{ label: "uncommitted" }, { label: "uncommitted" }]]) {
    await assert.rejects(run(fake(rows)), { code: "ERR_ASSERTION" });
  }
});
