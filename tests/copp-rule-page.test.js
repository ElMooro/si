"use strict";
/* copp-rule.html: the buy rule's own page. Khalid, 2027-01-02: "Never ever should khalid engine or any engine suggest to buy any stock when sp500 index is in a decline in copp",
   and "Also huge options volume on sp500 should interpreted accordingly" (beside it, never opening a buy) */
const test = require("node:test"), assert = require("node:assert/strict"), fs = require("node:fs"), path = require("node:path");
const R = path.join(__dirname, ".."), read = (f) => fs.readFileSync(path.join(R, f), "utf8"), P = read("copp-rule.html"), J = read("jh-copp-rule.js");

test("every box the script fills stands on the page, in numbered sections, and the tables keep their own order", () => {
  for (const id of new Set([...J.matchAll(/\$\('([a-z\-]+)'\)/g)].map((x) => x[1]))) assert.ok(P.includes('id="' + id + '"'), id);
  const sec = [...P.matchAll(/<section id="([\w-]+)" data-jh-sec="(\d)"/g)]; assert.deepEqual(sec.map((x) => +x[2]), [1, 2, 3, 4, 5, 6, 7, 8]); assert.equal(sec[6][1], "s-options");
  for (const t of P.match(/<table[^>]*>/g)) assert.match(t, /data-jh-own-order data-jh-nosort data-jhx-off/);
});

test("nothing lies over a line: the rule's colours stand in a strip above the plot", () => {
  assert.match(J, /y="4" width=.*height="8"/); assert.match(J, /top = o\.strip \? 22 : 10/); assert.match(J, /data\/copp-gate\/names\.json/);
});

test("1998, 2008 and 2019 to 2020 come first in the crisis table, and a missing reading reads as closed", () => {
  assert.match(J, /his = \{ '1998': 1, '2008': 1, '2019-20': 1 \}/); assert.match(J, /cw: 'industries'/); assert.match(J, /everything stays closed until it is back/);
  assert.match(J, /never opens a buy that Copp closes/);
});
