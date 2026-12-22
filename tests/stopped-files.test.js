"use strict";
const test = require("node:test"), assert = require("node:assert"), fs = require("fs"), path = require("path");
const S = require("../jh-stopped-files.js");
test("a stopped file is recognised by its address on the site and on the bucket, and nothing else is", () => {
  assert.equal(S.keyOf("https://justhodl.ai/portfolio/pnl-daily.json?t=1"), "portfolio/pnl-daily.json");
  assert.equal(S.keyOf("https://justhodl-data-proxy.raafouis.workers.dev/data/dark-pool.json"), "data/dark-pool.json");
  assert.equal(S.keyOf("/data/dark-pool-weekly.json"), null);
  assert.equal(S.keyOf("https://justhodl.ai/constructor"), null);
});
test("the notice drops out by itself once a file is written again", () => {
  const now = Date.parse("2026-12-22T00:00:00Z");
  assert.equal(S.stopped("data/dark-pool.json", "Mon, 21 Dec 2026 10:00:00 GMT", now), null);
  assert.equal(S.stopped("data/dark-pool.json", "Fri, 16 Oct 2026 21:41:00 GMT", now).toISOString().slice(0, 10), "2026-10-16");
  assert.equal(S.stopped("data/dark-pool.json", null, now).toISOString().slice(0, 10), "2026-10-16");
});
test("files of one retired engine are one line, and every live page named exists", () => {
  const r = S.rows([{ key: "portfolio/pnl-daily.json", day: new Date("2026-06-01") }, { key: "portfolio/state.json", day: new Date("2026-04-25") }]);
  assert.equal(r.length, 1);
  assert.equal(r[0].day.toISOString().slice(0, 10), "2026-06-01");
  for (const k of Object.keys(S.FILES)) if (S.FILES[k][2]) assert.ok(fs.existsSync(path.join(__dirname, "..", S.FILES[k][2])), S.FILES[k][2]);
});
