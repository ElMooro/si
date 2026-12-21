// Khalid, 2026-12-21 17:33 UTC: "I dont know if i have an engine for theme: which basically pick the hottest theme and etf thats
// gaining momentum and atrraction and huge etf inflows ... It would also have a hearmap that would rank the etfs and stocks based
// on that". The page behind /theme-heat.html (jh-theme-heat.js), its GO commands and the desktop Heatmaps entry.
const test = require("node:test");
const assert = require("node:assert");
const fs = require("fs");
const path = require("path");

const root = path.join(__dirname, "..");
const read = (p) => fs.readFileSync(path.join(root, p), "utf8");
const TH = require("../jh-theme-heat.js");
const doc = require("./fixtures/theme-heat/doc.json");
const hist = require("./fixtures/theme-heat/history.json");
const etfs = require("./fixtures/theme-heat/etfs.json");
const stocks = require("./fixtures/theme-heat/stocks.json");

test("the page has its numbered sections, change-on-a-year views and loads its script", () => {
  const html = read("theme-heat.html");
  for (const id of ["s-today", "s-map", "s-themes", "s-theme", "s-etfs", "s-stocks", "s-record", "s-method"]) assert.match(html, new RegExp('id="' + id + '"'));
  assert.match(html, /<script src="\/jh-theme-heat\.js\?v=/);
  assert.match(html, /<meta name="jh-primary-engine" content="justhodl-theme-heat">/);
  assert.match(html, /data-th-chart="yoy"/);
  assert.match(html, /data-th-chart="heatyoy"/);
  assert.match(html, /data-th-mode="year"/);
  assert.match(html, /survivorship/);
});

test("S&P 500 is pinned on top of the theme, fund and stock tables, hottest next", () => {
  const t = TH.themesHtml(doc, doc.themes);
  const b = t.indexOf("<tr class='bench'"), first = t.indexOf("<tr data-id=");
  assert.ok(b > 0 && b < first);
  assert.ok(t.indexOf("data-id='" + doc.themes[0].id + "'") < t.indexOf("data-id='" + doc.themes[1].id + "'"));
  for (let i = 1; i < doc.themes.length; i++) assert.ok((doc.themes[i - 1].heat || 0) >= (doc.themes[i].heat || 0));
  const e = TH.etfsHtml(etfs.benchmark, etfs.etfs);
  assert.ok(e.indexOf("<tr class='bench'") < e.indexOf("<tr data-t="));
  const s = TH.stocksHtml(stocks.benchmark, stocks.stocks);
  assert.ok(s.indexOf("<tr class='bench'") < s.indexOf("<tr data-sym="));
  assert.match(s, /S&amp;P 500/);
});

test("heat maps: squarified tiles fill the box and every theme gets a tile", () => {
  const cells = TH.squarify([{ v: 6 }, { v: 6 }, { v: 4 }, { v: 3 }, { v: 2 }, { v: 2 }, { v: 1 }], 0, 0, 600, 400);
  const area = cells.reduce((a, c) => a + c.w * c.h, 0);
  assert.ok(Math.abs(area - 600 * 400) < 1e-6 && cells.length === 7);
  const html = TH.treemapHtml(doc.themes, { id: "themes", w: 1000, h: 480, size: (r) => r.aum || 2e8, label: (r) => r.name, title: (r) => r.name });
  assert.strictEqual((html.match(/class='th-cell'/g) || []).length, doc.themes.length);
  for (const m of Object.keys(TH.MODES)) assert.ok(TH.treemapHtml(doc.themes, { mode: m, w: 800, h: 400, size: () => 1, label: (r) => r.id, title: (r) => r.id }).length > 100, m);
  assert.notStrictEqual(TH.heatColor(90), TH.heatColor(10));
});

test("today tiles, tested record and change on a year", () => {
  const t = TH.todayHtml(doc);
  for (const s of ["S&amp;P 500", "Hottest theme", "Heating up fastest", "Biggest inflows", "Most attention"]) assert.ok(t.includes(s), s);
  const r = TH.recordHtml(doc);
  assert.match(r, /Hottest five themes, a year/);
  assert.match(r, /Each part alone/);
  assert.match(r, /Fund inflows/);
  assert.match(r, /EDGE|NONE|REVERSES|UNTESTED/);
  const y = TH.yoy([["2020-01", 100], ["2020-06", 1], ["2021-01", 120]]);
  assert.ok(y.length === 1 && y[0][0] === "2021-01" && Math.abs(y[0][1] - 20) < 1e-9);
  assert.deepStrictEqual(TH.yoyDiff([["2020-01", 40], ["2021-01", 70]]), [["2021-01", 30]]);
  assert.strictEqual(hist.spx[0][0], "1995-01");
  assert.strictEqual(TH.pct(-5), "\u22125.0%");
});

test("GO commands and the desktop Heatmaps entry", () => {
  const go = read("jh-chart-bbgo.js");
  for (const id of ["THEME", "THMAP", "THETF", "THSTK", "THREC"]) assert.match(go, new RegExp('id: "' + id + '"[^\\n]*href: "/theme-heat\\.html'));
  const reg = read("desktop/registry.json");
  assert.match(reg, /"page:\/theme-heat\.html\|Hottest themes heat map/);
  assert.ok(reg.indexOf("page:/money-flow-map.html") < reg.indexOf("page:/theme-heat.html"));
  assert.match(read("desktop/e2e/app.e2e.mjs"), /19h-theme-heat/);
});
