// Valuation bands (Khalid, 2026-12-23 16:53 UTC Bloomberg ask; GF / FA history with bands).
const test = require("node:test");
const assert = require("node:assert");
const fs = require("fs");
const path = require("path");
const V = require("../jh-value-bands.js");
const ROOT = path.join(__dirname, "..");
const B = [{ t: "AAA", name: "Alpha", st: { avg: 0.1 } }, { t: "BBB", st: { avg: 0.5 } }, { t: "CCC", st: { avg: 0.9 }, held: true }];

test("filters: cheap, dear, holdings, a ticker search", () => {
  assert.deepStrictEqual(V.filter(B, "cheap").map(r => r.t), ["AAA"]);
  assert.deepStrictEqual(V.filter(B, "dear").map(r => r.t), ["CCC"]);
  assert.deepStrictEqual(V.filter(B, "held").map(r => r.t), ["CCC"]);
  assert.deepStrictEqual(V.filter(B, "cheap", "bb").map(r => r.t), ["BBB"]);
  assert.deepStrictEqual(V.quantiles([5, 1, 3, 2, 4], [0, 0.5, 1]), [1, 3, 5]);
});

test("the band chart draws the multiple and its rolling ten-year lines, or the change on a year", () => {
  const rows = Array.from({ length: 100 }, (_, i) => { const o = ["20" + String(10 + Math.floor(i / 12)).padStart(2, "0") + "-" + String(i % 12 + 1).padStart(2, "0")]; o.pe = 15 + Math.sin(i / 5) * 3; return o; });
  const s = V.bandSvg(rows, "pe", 1000, 300, false);
  assert.match(s, /polyline class='now'/);
  assert.ok((s.match(/<polyline/g) || []).length >= 4);
  assert.match(V.bandSvg(rows, "pe", 1000, 300, true), /polyline class='now'/);
  assert.strictEqual(V.bandSvg(rows.slice(0, 10), "pe", 1000, 300, false), "");
});

test("the page loads the desk and is in the menus and GO", () => {
  const page = fs.readFileSync(path.join(ROOT, "value-bands.html"), "utf8");
  assert.match(page, /jh-value-bands\.js/);
  for (const id of ["vb-board", "vb-index", "vb-one", "vb-rec"]) assert.ok(page.includes('id="' + id + '"'), id);
  assert.match(fs.readFileSync(path.join(ROOT, "jh-chart-bbgo.js"), "utf8"), /id: "VBND".*\/value-bands\.html/);
  assert.match(fs.readFileSync(path.join(ROOT, "desktop", "registry.json"), "utf8"), /page:\/value-bands\.html\|/);
});
