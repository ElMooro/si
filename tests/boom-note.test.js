"use strict";
// jh-boom-note.js: the industry signs line on the pages that pick stocks (Khalid, 2026-12-30).
const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const R = path.join(__dirname, "..");
const N = require(path.join(R, "jh-boom-note.js"));
const D = { industries: [["Steel", 91, 88], ["Gold", 3, 21], ["Silver", 1, 39], ["Drug Stores", 50, 50]], t: { AAA: 0, BBB: 1, CCC: 3, NOW: 1 }, funds: { GDX: [1, 2] } };

test("the worst come first and the line says what the numbers mean", () => {
  const h = N.html(D, ["AAA", "BBB", "CCC", "GDX", "ZZZ"]);
  assert.match(h, /of the 4 names scored/); assert.match(h, /Worst, a reason to be careful:<\/span> <b>GDX<\/b> \(Gold 2\), <b>BBB<\/b> \(Gold 3\)\./); assert.match(h, /Best:<\/span> <b>AAA<\/b> \(Steel 91\)/);
  assert.equal(N.html(D, ["CCC", "ZZZ"]), ""); assert.match(N.html(D, ["AAA"]), /None sits in an industry with the worst signs/);
});

test("only real tickers count: chart links always, bare words like NOW never", () => {
  const cell = (t, a) => ({ children: [], textContent: t, getAttribute: (k) => (a || {})[k] || null }), link = (h) => ({ getAttribute: () => h, closest: () => null });
  const doc = { querySelectorAll: (s) => (s.startsWith("a[") ? [link("/chart.html?s=AAA"), link("/chart.html?symbol=BBB&x=1"), link("/chart.html?t=GDX"), link("/why.html?ticker=LMT")] : s.startsWith("tr[") ? [] : [cell("CCC"), cell("NOW"), cell("+3%"), cell("Buy"), cell("NOW", { "data-t": "NOW" })]) };
  assert.deepEqual(N.names(doc), ["AAA", "BBB", "GDX", "LMT", "CCC", "NOW"]);
  const bare = { querySelectorAll: (s) => (s.startsWith("a[") || s.startsWith("tr[") ? [] : [cell("NOW"), cell("LOW")]) }; assert.deepEqual(N.names(bare), []);
});

test("the drawer loads it on the same pages the script knows, and each of them exists", () => {
  const nav = fs.readFileSync(path.join(R, "jh-nav-drawer.js"), "utf8"), list = /JHBoomNote && \/\^\\\/\(([a-z|-]+)\)/.exec(nav)[1];
  for (const p of list.split("|")) assert.ok(N.pages.test("/" + p + ".html") !== N.raw.test("/" + p + ".html"), p);
  assert.match(N.sum(D), /Best:<\/span> <b>Steel<\/b> 91.*Worst, a reason to be careful:<\/span> <b>Drug Stores<\/b> 50/); for (const p of list.split("|")) assert.ok(fs.existsSync(path.join(R, p + ".html")), p);
});
