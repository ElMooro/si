// Khalid, 2026-12-19 15:37 UTC: "Add an icon under go that tracks different companies sp500 earnings growth or flat or dump. Also
// add a historical chart for also add there whatever tools hedge funds and institutional investors use to track that", then "Also
// add Dxy as indicator". The page behind /earnings-growth.html (jh-earnings-growth.js), its icon under GO and the chart panes.
const test = require("node:test");
const assert = require("node:assert");
const fs = require("fs");
const path = require("path");

const root = path.join(__dirname, "..");
const read = (p) => fs.readFileSync(path.join(root, p), "utf8");
const EG = require("../jh-earnings-growth.js");
const doc = require("./fixtures/earnings-growth/doc.json");
const hist = require("./fixtures/earnings-growth/history.json");

test("the page has its numbered sections and loads its script", () => {
  const html = read("earnings-growth.html");
  for (const id of ["s-today", "s-breadth", "s-eps", "s-sectors", "s-companies", "s-gauges", "s-dxy", "s-record", "s-method"]) assert.match(html, new RegExp('id="' + id + '"'));
  assert.match(html, /<script src="\/jh-earnings-growth\.js\?v=/);
  assert.match(html, /<meta name="jh-primary-engine" content="justhodl-earnings-growth">/);
  assert.match(html, /data-eg-b="yoy"/);            // change on a year view of breadth
  assert.match(html, /no free history of past estimates/);
});

test("S&P 500 is pinned on top of the sector and company tables, leaders next", () => {
  const sec = EG.sectorsHtml(doc);
  assert.ok(sec.indexOf("S&amp;P 500") < sec.indexOf("data-sec='" + doc.sectors[0].sector + "'"));
  const co = EG.companiesHtml(doc, doc.companies, null, "desc");
  const first = co.indexOf("<tr class='bench'"), firstCo = co.indexOf("<tr data-t=");
  assert.ok(first > 0 && first < firstCo);
  assert.ok(co.indexOf("data-t='" + doc.companies[0].t + "'") < co.indexOf("data-t='" + doc.companies[1].t + "'"));
});

test("filters and sorting", () => {
  const rows = doc.companies;
  assert.ok(EG.filterRows(rows, "growing").every((r) => r.cls === "growing"));
  assert.ok(EG.filterRows(rows, "up").every((r) => r.cls === "growing" && r.cls_ago === "falling"));
  assert.strictEqual(EG.filterRows(rows, "all").length, rows.length);
  const byG = EG.sortRows(rows.filter((r) => typeof r.g === "number"), "g", "desc");
  for (let i = 1; i < byG.length; i++) assert.ok(byG[i - 1].g >= byG[i].g);
  const byT = EG.sortRows(rows, "t", "asc");
  assert.ok(byT[0].t <= byT[byT.length - 1].t);
});

test("change on a year, quarter growth and percent formatting", () => {
  const y = EG.yoyDiff(["a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m"], [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 20]);
  assert.deepStrictEqual(y, [["m", 19]]);
  const q = EG.quarterYoY([["2025-01", 1], ["2025-04", 1], ["2025-07", 1], ["2025-10", 1], ["2026-01", 1.2]]);
  assert.ok(Math.abs(q[4][3] - 20) < 1e-9 && q[0][3] === null);
  assert.strictEqual(EG.pct(12.34), "+12.3%");
  assert.strictEqual(EG.pct(-5), "\u22125.0%");
  assert.strictEqual(EG.pct(999), ">+500%");
  const hist12 = EG.pairs(hist.months, hist.fields.net, hist.months[100]);
  assert.strictEqual(hist12[0][0], hist.months[100]);
});

test("today, gauges, the tested record and the dollar index lead", () => {
  const t = EG.todayHtml(doc);
  assert.match(t, /S&amp;P 500 earnings growth/);
  assert.match(t, /Dollar index/);
  const g = EG.gaugesHtml(doc);
  for (const x of doc.gauges) assert.ok(g.includes(x.label.replace(/&/g, "&amp;")) || g.includes(x.label), x.label);
  const r = EG.recordHtml(doc);
  assert.match(r, /Hold the S&amp;P 500 all the time/);
  for (const x of doc.record.gauges) assert.ok(r.includes(x.name.replace(/&/g, "&amp;")), x.name);
  assert.match(r, /TESTED EDGE|CUTS RISK|NO EDGE/);
  const d = EG.dxyLeadHtml(doc);
  assert.match(d, /Next 6 months/); assert.match(d, /LEADS EARNINGS|NO LEAD/);
});

test("an Earnings growth icon under GO (site drawer and Windows app), GO commands, desktop menu, chart panes and icons", () => {
  const T = require("../jh-tool-cats.js");
  const c = T.byId("t-earn");
  assert.ok(c && c.label === "Earnings growth" && c.links.every(([h]) => /^\//.test(h)));
  assert.ok(c.links.some(([h]) => h === "/earnings-growth.html#s-companies"));
  const go = read("jh-chart-bbgo.js");
  for (const id of ["EARNG", "EBRTH", "EGSEC", "EGCO", "EGAUGE", "EGDXY"]) assert.match(go, new RegExp('id: "' + id + '"'));
  assert.match(read("desktop/registry.json"), /page:\/earnings-growth\.html\|/);
  const ui = read("jh-fred-ui.js"), s1 = ui.indexOf('["ind", "xscore", "Score"'), s2 = ui.indexOf('["ind", "xeps", "EPS"'), s3 = ui.indexOf('["ind", "xdxy", "DXY"');
  assert.ok(s1 > 0 && s2 > s1 && s3 > s2, "EPS and DXY icons follow Score on the Quant line");
  const eng = read("jh-chart-engine.js");
  assert.ok(eng.includes('{id:"xeps",n:"S&P 500 earnings breadth and growth",on:0,cat:"Quant",k:"quant",c:"#ffb300"},'));
  assert.ok(eng.includes('{id:"xdxy",n:"Dollar index vs S&P 500 earnings",on:0,cat:"Quant",k:"quant",c:"#42a5f5"},'));
  const L = require("./fixtures/chart-earngrowth/pairs.json");
  const sha = (s) => require("crypto").createHash("sha256").update(s).digest("hex");
  const ledger = require("./helpers/chart-macro-line-preservation.cjs");
  assert.strictEqual(sha(ledger.peelVolYoY(eng, "jh-chart-engine.js")), L["jh-chart-engine.js"].after);   // volume change layer (Dec 19 16:19) sits on top
  assert.strictEqual(sha(ledger.peelEarnGrowth(eng, "jh-chart-engine.js")), L["jh-chart-engine.js"].before);
});

test("the chart panes draw breadth and the dollar from the engine's history, on every chart", () => {
  const QT = require("../jh-chart-quant.js");
  assert.ok(QT.ids.includes("xeps") && QT.ids.includes("xdxy"));
  QT._set("egh", hist); QT._set("egd", doc);
  const made = [];
  const series = () => ({ setData(d) { this.data = d; }, applyOptions() {} });
  const c = { addHistogramSeries(o) { const s = series(); s.opts = o; made.push(s); return s; }, addLineSeries(o) { const s = series(); s.opts = o; made.push(s); return s; }, priceScale() { return { applyOptions() {} }; } };
  const ve = { textContent: "", title: "", style: {} }, head = { querySelector: () => ve, title: "" };
  const bars = [];
  const t0 = Date.UTC(2020, 0, 2) / 1000;
  for (let i = 0; i < 600; i++) bars.push({ time: t0 + i * 86400, close: 100 + i / 10 });
  const pts = QT.draw({ c, d: bars, o: { id: "xeps" }, head, out: [], sym: "SPY" });
  assert.ok(pts && pts.length > 100);
  assert.match(ve.textContent, /^Earnings breadth: \d+ of \d+ S&P 500 companies growing/);
  assert.match(ve.title, /2011-2026/); assert.match(ve.title, /earnings-growth/);
  const pts2 = QT.draw({ c, d: bars, o: { id: "xdxy" }, head, out: [], sym: "SPY" });
  assert.ok(pts2 && pts2.length > 100);
  assert.match(ve.textContent, /^Dollar index \d/);
  assert.match(ve.title, /Next 6 months/);
});

// Khalid, 2026-12-20 15:04 UTC: "Add change from a year ago to sp500 earning breadth and growth and all the indicators".
test("1.1.0: a change-from-a-year-ago view on every chart, table and gauge, and its tested record", () => {
  const html = read("earnings-growth.html");
  for (const a of ['data-eg-b="yoy"', 'data-eg-e="yoy"', 'data-eg-s="yoy"', 'data-eg-g="yoy"', 'data-eg-d="yoy"', 'data-eg-f="faster"', 'id="s-yoy"', 'id="eg-yoyrec"'])
    assert.ok(html.includes(a), a);
  const yp = EG.yoyPct(["a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m"], [10, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 12]);
  assert.strictEqual(yp.length, 1); assert.strictEqual(yp[0][0], "m"); assert.ok(Math.abs(yp[0][1] - 20) < 1e-9);
  const co = EG.companiesHtml(doc, doc.companies.slice(0, 5));
  assert.ok(/Growth a year ago/.test(co) && /Change in growth on a year/.test(co));
  const r = doc.companies.find((x) => typeof x.dg === "number");
  assert.ok(r && Math.abs(r.dg - (r.g - r.g_ago)) < 0.06);
  const heads = co.match(/<th[ >]/g).length, bench = co.split("<tr class='bench'>")[1].split("</tr>")[0].match(/<td/g).length;
  assert.strictEqual(bench, heads, "S&P 500 row fills every column");
  const se = EG.sectorsHtml(doc);
  assert.ok(/Net change on a year/.test(se) && /Growth change on a year/.test(se));
  assert.strictEqual(se.split("<tr class='bench'")[1].split("</tr>")[0].match(/<td/g).length, se.match(/<th[ >]/g).length);
  const yr = EG.yoyRecordHtml(doc);
  assert.strictEqual((yr.match(/data-yoy=/g) || []).length, doc.yoy_record.items.length);
  assert.ok(/Net earnings breadth/.test(yr) && /Dollar index/.test(yr) && /2011 on/.test(yr));
  const gz = EG.gaugesHtml(doc);
  assert.ok(/Companies falling/.test(gz) && /10-year Treasury yield/.test(gz));
  assert.ok(/on a year/.test(EG.todayHtml(doc)));
  assert.strictEqual(EG.filterRows(doc.companies, "faster").every((x) => x.dg > 0), true);
});

test("1.1.0: the chart's earnings panes switch between level and change on a year", () => {
  const Q = require("../jh-chart-quant.js");
  const H = { months: ["2020-01","2020-02","2020-03","2020-04","2020-05","2020-06","2020-07","2020-08","2020-09","2020-10","2020-11","2020-12","2021-01"],
    fields: { net: [10, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 25], dxy: [100, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 110] } };
  assert.strictEqual(Q.egVals(H, "net~yoy")[12], 15);
  assert.ok(Math.abs(Q.egVals(H, "dxy~pct")[12] - 10) < 1e-9);
  assert.strictEqual(Q.egVals(H, "net~yoy")[0], null);
  assert.strictEqual(Q.egMode("xeps"), "level");
  assert.strictEqual(Q.egMode("xdxy"), "yoy");
  const src = read("jh-chart-quant.js");
  assert.ok(/Change on a year/.test(src) && /jh_egm_/.test(src));
});
