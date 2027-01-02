// Who is buying (Khalid, 2026-12-24 00:10 UTC: institutional, insider, retail and ETF buying and selling).
const test = require("node:test");
const assert = require("node:assert");
const fs = require("fs");
const path = require("path");
const W = require("../jh-who-buys.js");
const ROOT = path.join(__dirname, "..");
const B = [{ t: "AAA", name: "Alpha", read: "both", fund: "arriving", held: true }, { t: "BBB", read: "insiders", fund: "steady" }, { t: "CCC", read: "none", fund: "leaving" }];

test("filters: both, insiders (with both), funds arriving and leaving, holdings, a ticker search", () => {
  const f = (m, q) => W.filter(B, m, q).map(r => r.t).join();
  assert.deepStrictEqual([f("both"), f("insiders"), f("funds"), f("out"), f("held"), f("all"), f("both", "cc")], ["AAA", "AAA,BBB", "AAA", "CCC", "AAA", "AAA,BBB,CCC", "CCC"]);
});

test("lines draw every series on one time axis and skip gaps; too little data draws nothing", () => {
  const p = Array.from({ length: 40 }, (_, i) => [String(2013 + Math.floor(i / 4)) + "-" + ["03", "06", "09", "12"][i % 4], i === 5 ? null : Math.sin(i / 4)]);
  const s = W.lineSvg([{ c: "#fff", p }, { c: "#f00", p: p.slice(10) }], 1000, 300, v => v.toFixed(1), true);
  assert.strictEqual((s.match(/<polyline class='now'/g) || []).length, 2);
  assert.ok(!s.includes("NaN"));
  assert.strictEqual(W.lineSvg([{ c: "#fff", p: p.slice(0, 5) }], 1000, 300, String), "");
});

test("insider bars: buyers above the line, sellers below", () => {
  const s = W.barSvg([["2008-03", 2, 0], ["2020-05", 0, 5]], 1000, 200);
  assert.ok(s.includes("#22c55e") && s.includes("#ef4444") && !s.includes("NaN"));
  assert.strictEqual(W.barSvg([], 1000, 200), "");
});

test("the page loads the desk and is in the menus and GO", () => {
  const page = fs.readFileSync(path.join(ROOT, "who-buys.html"), "utf8");
  assert.match(page, /jh-who-buys\.js/);
  for (const id of ["wb-tiles", "wb-ins", "wb-funds", "wb-board", "wb-one", "wb-etfs", "wb-rec", "wb-time"]) assert.ok(page.includes('id="' + id + '"'), id);
  assert.match(fs.readFileSync(path.join(ROOT, "jh-chart-bbgo.js"), "utf8"), /id: "WBUY".*\/who-buys\.html/);
  assert.match(fs.readFileSync(path.join(ROOT, "desktop", "registry.json"), "utf8"), /page:\/who-buys\.html\|/);
});
