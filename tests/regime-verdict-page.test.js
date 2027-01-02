// Khalid, 2026-12-19 17:48 UTC: "consolidate all my engines to be able to come up with one unified decision that takes all the info
// from various engines and process them and analyze them to come up with one single decision for ex: risk on , risk off, inflation,
// deflation etc". The page behind /regime-verdict.html (jh-regime-verdict.js), its icon under GO and the chart pane.
const test = require("node:test");
const assert = require("node:assert");
const fs = require("fs");
const path = require("path");

const root = path.join(__dirname, "..");
const read = (p) => fs.readFileSync(path.join(root, p), "utf8");
const RV = require("../jh-regime-verdict.js");
const doc = require("./fixtures/regime-verdict/doc.json");
const hist = require("./fixtures/regime-verdict/history.json");

test("the page has its numbered sections and loads its script", () => {
  const html = read("regime-verdict.html");
  for (const id of ["s-today", "s-axes", "s-history", "s-engines", "s-record", "s-method"]) assert.match(html, new RegExp('id="' + id + '"'));
  assert.match(html, /<script src="\/jh-regime-verdict\.js\?v=/);
  assert.match(html, /<meta name="jh-primary-engine" content="justhodl-regime-verdict">/);
  assert.match(html, /data-rv-hv="yoy"/);   // change on a year view
});

test("the decision leads with risk on or off and the growth and inflation calls", () => {
  const h = RV.headlineHtml(doc);
  assert.match(h, new RegExp(doc.headline.risk.toUpperCase()));
  assert.ok(h.includes(doc.headline.macro));
  const tiles = RV.axisTilesHtml(doc);
  assert.strictEqual((tiles.match(/class='pm-tile rv-tile'/g) || []).length, 7);
  assert.ok(tiles.indexOf("data-ax='risk'") < tiles.indexOf("data-ax='inflation'"), "risk first");
  assert.strictEqual(RV.axisOrder(doc.axes)[0].id, "risk");
});

test("readings are listed weighted first, and every engine row with S&P 500 readings on top", () => {
  const ax = doc.axes.find((a) => a.id === "inflation");
  const lg = RV.legsHtml(ax);
  const firstTested = ax.legs.find((g) => g.tested), firstUntested = ax.legs.find((g) => !g.tested);
  assert.ok(lg.indexOf(firstTested.name) < lg.indexOf(firstUntested.name));
  const rows = RV.engineOrder(doc.engines);
  assert.match(rows[0].engine, /S&P 500/);
  assert.match(RV.enginesHtml(doc), /<a href='\/crisis-score\.html'>/);
});

test("history since 1996 with a change on a year", () => {
  assert.strictEqual(hist.months[0], "1996-01");
  const y = RV.yoyDiff(hist.months, hist.axes.risk);
  assert.strictEqual(y[0][0], "1997-01");
  const i = hist.months.length - 1;
  if (typeof hist.axes.risk[i] === "number" && typeof hist.axes.risk[i - 12] === "number") assert.ok(Math.abs(y[y.length - 1][1] - (hist.axes.risk[i] - hist.axes.risk[i - 12])) < 1e-9);
  assert.match(RV.recordHtml(doc), /2011 onward \(never seen\)/);
});

test("an icon under GO, GO codes, the chart pane and the Windows app all point at it", () => {
  const T = require("../jh-tool-cats.js");
  const c = T.cats.find((x) => x.id === "t-regime");
  assert.ok(c && c.links[0][0] === "/regime-verdict.html#s-today");
  assert.match(read("jh-chart-bbgo.js"), /id: "REGIME", n: "Market regime verdict/);
  assert.match(read("jh-chart-engine.js"), /\{id:"xrgm",n:"Market regime verdict \(every engine\)",on:0,cat:"Quant",k:"quant",c:"#f97316"\},/);
  assert.match(read("jh-fred-ui.js"), /\["ind", "xrgm", "Verdict", /);
  const Q = require("../jh-chart-quant.js");
  assert.ok(Q.ids.includes("xrgm"));
  assert.match(read("desktop/registry.json"), /page:\/regime-verdict\.html\|Market regime verdict/);
  assert.match(read("desktop/e2e/app.e2e.mjs"), /'t-regime', \/Market regime\//);
});

test("the chart pane draws the risk score with the inflation and growth scores", () => {
  const Q = require("../jh-chart-quant.js");
  Q._set("rvh", hist); Q._set("rvd", doc);
  const made = [];
  const series = (opts) => ({ opts, setData(d) { this.data = d; }, applyOptions() {}, createPriceLine() { return {}; } });
  const c = { addHistogramSeries: (o) => { const s = series(o); made.push(s); return s; }, addLineSeries: (o) => { const s = series(o); made.push(s); return s; }, priceScale: () => ({ applyOptions() {} }) };
  const ve = { textContent: "", title: "", querySelector: () => null }, headEl = { querySelector: (q) => (q === ".osc-v" ? ve : null) };
  const d = []; for (let k = 0; k < 400; k++) d.push({ time: Date.UTC(1995, 0, 1) / 1000 + k * 86400 * 30, close: 100 + k });
  const out = Q.draw({ c, d, o: { id: "xrgm" }, head: headEl, out: [], sym: "SPY" });
  assert.ok(Array.isArray(out) && out.length > 300);
  assert.ok(made.some((s) => s.opts && s.opts.title === "risk score"));
  assert.ok(made.some((s) => s.opts && s.opts.title === "inflation score"));
  assert.match(Q.tip("xrgm"), /1996-2010/);
});
