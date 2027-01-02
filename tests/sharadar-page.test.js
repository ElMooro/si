// Khalid, 2026-12-24 01:57 UTC: "Make sure you put an icon for sharadar under go so i can review its data". Made-up figures only.
const test = require("node:test"), assert = require("node:assert"), fs = require("fs"), path = require("path");
const ROOT = path.join(__dirname, ".."), S = require("../jh-sharadar.js");
const read = (p) => fs.readFileSync(path.join(ROOT, p), "utf8");

test("change on a year: a year before, or the last session up to ten days earlier; never against zero or a loss", () => {
  const p = [["2024-02-29", 10], ["2025-02-28", 12], ["2026-02-28", 6]];
  assert.deepStrictEqual(S.onYear(p).map((r) => [r[0], +r[1].toFixed(3)]), [["2026-02-28", -0.5]]);
  assert.deepStrictEqual(S.onYear([["2025-01-03", 10], ["2026-01-05", 11]]).map((r) => +r[1].toFixed(3)), [0.1]);
  assert.deepStrictEqual(S.onYear([["2025-01-03", 10], ["2026-03-05", 11]]), []);
  assert.deepStrictEqual(S.onYear([["2025-01-03", -2], ["2026-01-03", 3]]), []);
  assert.deepStrictEqual(S.onYear([["2025-01-03", -2], ["2026-01-03", 3]], true), [["2026-01-03", 5]]);
});
test("a long record keeps its spikes, the S&P 500 stays on top, blanks sort last", () => {
  const p = Array.from({ length: 5000 }, (_, i) => [String(i), i === 2222 ? 999 : 1]);
  const t = S.thin(p, 300);
  assert.ok(t.length <= 601 && t.some((r) => r[1] === 999));
  const rows = [["SPY", 1], ["B", 2], ["C", null], ["A", 9]];
  assert.deepStrictEqual(S.sortBoard(rows, 1, true).map((r) => r[0]), ["SPY", "A", "B", "C"]);
  assert.deepStrictEqual(S.sortBoard(rows, 1, false).map((r) => r[0]), ["SPY", "B", "A", "C"]);
});
test("missing days in words, and a saved file no spreadsheet runs", () => {
  assert.strictEqual(S.gapWords({ gaps: ["x"], gap_unit: "trading days" }), "1 trading day");
  assert.strictEqual(S.gapWords({ gaps: [], gap_unit: "months" }), "none");
  assert.strictEqual(S.lateWords(0), "up to date");
  assert.strictEqual(S.csv(["a", "b"], [["=1+1", 'x,"y"'], [null, -3]]), "a,b\n'=1+1,\"x,\"\"y\"\"\"\n,-3");
});
test("the chart draws lines, bars and reads a day", () => {
  const p = Array.from({ length: 30 }, (_, i) => [1997 + i + "-06-30", i - 5]);
  const c = S.draw({ w: 800, h: 300, zero: true, bars: 1, fmt: String, series: [{ c: "#fff", name: "x", p }] });
  assert.strictEqual((c.svg.match(/class='b'/g) || []).length, 30);
  assert.strictEqual(c.at(10000).v[0], 24);
  assert.strictEqual(S.draw({ w: 800, h: 300, fmt: String, series: [{ c: "#fff", p: [] }] }), null);
});
test("licensed figures come only through his own sign-in and are kept nowhere in the browser", () => {
  const js = read("jh-sharadar.js"), page = read("sharadar.html");
  assert.match(js, /api\.justhodl\.ai\/owner-api\/sharadar\//);
  assert.match(js, /Authorization: "Bearer " \+ tok/);
  assert.deepStrictEqual([...js.matchAll(/["'](\/data\/[^"']+)["']/g)].map((m) => m[1]), ["/data/sharadar-coverage.json"]);
  assert.doesNotMatch(js, /localStorage|sessionStorage|indexedDB|caches\./);
  assert.match(page, /private-artifacts\.js/);
  for (const id of ["s-now", "s-board", "s-one", "s-tables", "s-cover", "s-rows"]) assert.match(page, new RegExp('id="' + id + '"'));
  assert.doesNotMatch(js + page, /[\u2014\u2013]/);
});
test("the icon, the GO command and the Windows menu open it", () => {
  const T = require("../jh-tool-cats.js"), c = T.cats.find((x) => x.id === "t-shar");
  assert.ok(c.top && c.label === "Sharadar data");
  assert.match(read("jh-chart-bbgo.js"), /id: "SHDR".*\/sharadar\.html/);
  assert.match(read("desktop/registry.json"), /page:\/sharadar\.html\|/);
});
