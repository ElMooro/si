// Futures curves desk (Khalid, 2026-12-23 16:53 UTC: "Also keep adding features and tools and data from bloomberg that my system don't have").
const test = require("node:test");
const assert = require("node:assert");
const fs = require("fs");
const path = require("path");
const F = require("../jh-futures-curves.js");
const ROOT = path.join(__dirname, "..");

test("a curve draws today's line and a month ago's, coloured by shape", () => {
  const row = { name: "Crude", today: { shape: "backwardation", points: [["Feb 27", 82], ["Mar 27", 81], ["Apr 27", 80]] }, month_ago: { points: [["Feb 27", 70], ["Mar 27", 71], ["Apr 27", 72]] } };
  const s = F.curveSvg(row, 230, 90, false);
  assert.match(s, /polyline class='now' fill='none' stroke='#22c55e'/);
  assert.match(s, /polyline class='ago'/);
  assert.strictEqual((s.match(/<circle/g) || []).length, 3);
  const big = F.curveSvg(row, 900, 280, true);
  assert.match(big, />Mar 27</);
  assert.strictEqual(F.curveSvg({ today: { points: [["Feb 27", 1]] } }, 10, 10), "");
});

test("the energy history draws level and change on a year, with a zero line", () => {
  const rows = Array.from({ length: 60 }, (_, i) => ["19" + (85 + Math.floor(i / 12)) + "-" + String(i % 12 + 1).padStart(2, "0"), Math.sin(i) / 40, 0, 20, i >= 12 ? Math.cos(i) / 50 : null]);
  assert.match(F.histSvg(rows, "level", 1000, 300), /<polyline/);
  assert.match(F.histSvg(rows, "yoy", 1000, 300), /<polyline/);
  assert.strictEqual(F.histSvg(rows.slice(0, 5), "level", 1000, 300), "");
});

test("groups filter and shapes count", () => {
  const b = [{ group: "Energy", today: { shape: "contango" } }, { group: "Metals", today: { shape: "backwardation" } }, { group: "Metals", today: { shape: "mixed" } }];
  assert.strictEqual(F.filter(b, "Metals").length, 2);
  assert.strictEqual(F.filter(b, "All").length, 3);
  assert.deepStrictEqual(F.counts(b), { backwardation: 1, contango: 1, mixed: 1 });
});

test("the page loads the desk, leaves its own order alone, and is in the menus and GO", () => {
  const page = fs.readFileSync(path.join(ROOT, "futures-curves.html"), "utf8");
  assert.match(page, /jh-futures-curves\.js/);
  assert.match(page, /data-jh-own-order/);
  for (const id of ["fc-board", "fc-curves", "fc-big", "fc-hist", "fc-rec"]) assert.ok(page.includes('id="' + id + '"'), id);
  assert.match(fs.readFileSync(path.join(ROOT, "jh-chart-bbgo.js"), "utf8"), /id: "CCRV".*\/futures-curves\.html/);
  assert.match(fs.readFileSync(path.join(ROOT, "desktop", "registry.json"), "utf8"), /page:\/futures-curves\.html\|/);
});

test("energy stocks draw this year's line inside the 5-year band", () => {
  const band = Array.from({ length: 20 }, (_, i) => ["2026-" + String(1 + Math.floor(i / 2)).padStart(2, "0") + "-0" + (1 + (i % 2) * 7), 420000 + i * 1000, 430000, 400000, 460000]);
  const s = F.stocksSvg({ band, div: 1000 }, 300, 150);
  assert.match(s, /<polygon/);
  assert.match(s, /polyline class='now'/);
  assert.strictEqual(F.stocksSvg({ band: band.slice(0, 3) }, 300, 150), "");
});
