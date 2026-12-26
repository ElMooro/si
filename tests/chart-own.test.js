"use strict";
/* a ticker of his lists always draws: jh-chart-own.js steps in only where the chart has nothing, is late, or the row is a match */
const test = require("node:test"), assert = require("node:assert/strict"), fs = require("node:fs"), path = require("node:path"), vm = require("node:vm");
const SRC = fs.readFileSync(path.join(__dirname, "..", "jh-chart-own.js"), "utf8");
function page(files, orig, extra) {
  const asked = [], w = { console, setTimeout: (f, ms) => setTimeout(f, Math.min(ms, 30)), clearTimeout, setInterval: () => 0, clearInterval() {}, Promise, URLSearchParams,
    fetch: async (u) => { asked.push(u); const k = Object.keys(files).find((x) => String(u).includes(x)); return k ? { ok: true, status: 200, json: async () => files[k], clone() { return this; } } : { ok: false, status: 404, json: async () => ({}) }; },
    JHChartCatalog: { __exprHooked: true, klines: orig, isWarehouse: () => false }, ...extra };
  w.window = w; vm.runInNewContext(SRC, w); return { w, asked };
}
const row = (k, n = 20) => ({ n: "A name", u: "", k, h: "closest stand-in: REM", d: [18000, ...Array(n - 1).fill(7)], v: Array.from({ length: n }, (_, i) => 10 + i) });
const file = (s, r) => { const w = page({}, () => null).w, h = w.JHChartOwn.slot(s); return { ["/s/" + h.toString(16).padStart(2, "0") + ".json"]: { [s]: r } }; };
test("the page and the daily run agree on the file", () => { const w = page({}, () => null).w; assert.deepEqual(["AMEX:EWT", "FTSE:FNMR", "TVC:US10Y-TVC:US02Y"].map((s) => w.JHChartOwn.slot(s)), [199, 7, 54]); });
test("a row read from a match is drawn at once and says what it is read from", async () => {
  let n = 0; const { w } = page(file("FTSE:FNMR", row("s")), () => { n++; return null; });
  const r = await w.JHChartCatalog.klines("FTSE:FNMR", "1d", false);
  assert.equal(n, 0); assert.equal(r.d.length, 20); assert.match(r.src, /weekly closes · closest stand-in: REM/); assert.equal(r.d[1].time - r.d[0].time, 7 * 86400); assert.equal(r.d[3].close, 13); assert.equal(r.d[3].open, 12);
});
test("a chart with its own bars keeps them; one with none, or too slow, gets the line", async () => {
  const good = { d: Array(30).fill({ close: 1 }), src: "own" }, f = file("LSE:EMME", row("c"));
  assert.equal((await page(f, async () => good).w.JHChartCatalog.klines("LSE:EMME", "1d", false)).src, "own");
  assert.match((await page(f, async () => null).w.JHChartCatalog.klines("LSE:EMME", "1d", false)).src, /Your watchlist line/);
  assert.match((await page(f, () => new Promise(() => {})).w.JHChartCatalog.klines("LSE:EMME", "1d", false)).src, /Your watchlist line/);
});
test("real daily bars from the directory are left to the chart", async () => {
  const f = { ...file("NYSE:SYK", row("c")), "/series?id=": { id: "NYSE:SYK", freq: "D", ohlc: Array.from({ length: 90 }, (_, i) => [new Date(1.7e12 + i * 864e5).toISOString().slice(0, 10), 1, 3, .5, 2]) } };
  assert.equal(await page(f, async () => null).w.JHChartCatalog.klines("NYSE:SYK", "1d", false), null);
});
test("a ticker that is not on his lists, and a quiet read, are never touched", async () => {
  const p = page({}, async () => "theirs"); assert.equal(await p.w.JHChartCatalog.klines("NYSE:XYZ", "1d", false), "theirs");
  const q = page({}, async () => "theirs"); assert.equal(await q.w.JHChartCatalog.klines("NYSE:XYZ", "1d", true), "theirs"); assert.equal(q.asked.length, 0);
  assert.equal(await q.w.JHChartCatalog.klines("AAPL", "1d", false), "theirs"); assert.equal(q.asked.length, 0);
});
