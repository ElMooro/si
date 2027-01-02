// Debt due within a year (Khalid, 2026-12-23 16:53 UTC Bloomberg ask; DDIS read as a fund's risk officer reads it).
const test = require("node:test");
const assert = require("node:assert");
const fs = require("fs");
const path = require("path");
const D = require("../jh-debt-due.js");
const ROOT = path.join(__dirname, "..");
const B = [{ t: "AAA", name: "Alpha", sector: "Energy", sp500: true, squeeze: true, tight: true }, { t: "BBB", sector: "Energy", sp500: true, squeeze: false, tight: true },
  { t: "CCC", sector: "Technology", sp500: true, squeeze: false, tight: false }, { t: "MSTR", sector: "Technology", sp500: false, held: true, squeeze: true, tight: true }];

test("filters: squeezed, tight, holdings, a ticker search", () => {
  assert.deepStrictEqual(D.filter(B, "squeeze").map(r => r.t), ["AAA", "MSTR"]);
  assert.deepStrictEqual(D.filter(B, "tight").map(r => r.t), ["AAA", "BBB", "MSTR"]);
  assert.deepStrictEqual(D.filter(B, "held").map(r => r.t), ["MSTR"]);
  assert.deepStrictEqual(D.filter(B, "squeeze", "cc").map(r => r.t), ["CCC"]);
  assert.deepStrictEqual(D.filter(B, "all", "alpha").map(r => r.t), ["AAA"]);
});

test("sectors count only S&P 500 members, most squeezed first", () => {
  const s = D.bySector(B);
  assert.strictEqual(s[0].sector, "Energy");
  assert.strictEqual(s[0].share, 0.5);
  assert.strictEqual(s[1].n, 1);
});

test("the history draws share, cover and change on a year", () => {
  const rows = Array.from({ length: 30 }, (_, i) => ["20" + (10 + Math.floor(i / 12)) + "-" + String(i % 12 + 1).padStart(2, "0"), 400, 20, 50, 0.05 + i / 1000, 2 + i / 100, i >= 12 ? 0.012 : null]);
  for (const m of ["share", "cover", "yoy"]) assert.match(D.histSvg(rows, m, 1000, 300), /<polyline/, m);
});

test("the page loads the desk and is in the menus and GO", () => {
  const page = fs.readFileSync(path.join(ROOT, "debt-due.html"), "utf8");
  assert.match(page, /jh-debt-due\.js/);
  assert.match(page, /data-jh-own-order/);
  for (const id of ["dd-board", "dd-held", "dd-sectors", "dd-hist", "dd-rec"]) assert.ok(page.includes('id="' + id + '"'), id);
  assert.match(fs.readFileSync(path.join(ROOT, "jh-chart-bbgo.js"), "utf8"), /id: "DDIS".*\/debt-due\.html/);
  assert.match(fs.readFileSync(path.join(ROOT, "desktop", "registry.json"), "utf8"), /page:\/debt-due\.html\|/);
});
