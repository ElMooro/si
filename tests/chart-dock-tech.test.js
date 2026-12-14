'use strict';
// Khalid, 2026-12-14 16:38 UTC: "The visuals shojld cover the entire stock history and it should be an interactive chart. Next to visuals you
// should add : Technical: its should first show trend in 3M , 1M, 1 week, 1 day. Start from big time frame to small ... Do the same for its
// industry etf and its industry leaders."
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const ROOT = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(ROOT, f), 'utf8');
const SRC = read('jh-chart-dock-tech.js'), RES = read('jh-chart-dock-research.js'), DP = read('jh-chart-dock-plus.js'), DESK = read('jh-chart-ai-desk.js');

function load(src, name) {
  const win = { document: {}, localStorage: { getItem: () => null, setItem() {} } };
  const ctx = vm.createContext({ window: win, setTimeout: () => 0, Math, Date, JSON, Object, Array, String, Number, isFinite, Promise, encodeURIComponent, Intl });
  vm.runInContext(src, ctx);
  return win[name];
}
const T = load(SRC, 'JHDockTech');
// Deterministic daily bars shaped for each check (test input only; nothing here is drawn on the site).
function series(closes, vol) {
  let t = Date.parse('2016-01-04T21:00:00Z') / 1000; const out = [];
  closes.forEach((c, i) => { while ([0, 6].includes(new Date(t * 1000).getUTCDay())) t += 86400; out.push({ time: t, open: c * 0.998, high: c * 1.01, low: c * 0.99, close: c, volume: vol ? vol(i) : 1e6 }); t += 86400; });
  return out;
}
const climb = series(Array.from({ length: 2000 }, (_, i) => 50 * Math.pow(1.0006, i) * (1 + 0.03 * Math.sin(i / 9))));
const fall = series(Array.from({ length: 2000 }, (_, i) => 200 * Math.pow(0.9994, i) * (1 + 0.03 * Math.sin(i / 9))));
const flat = series(Array.from({ length: 2000 }, (_, i) => 100 * (1 + 0.04 * Math.sin(i / 7))));

test('loads after the research tabs and sits next to Visuals; loaders bumped', () => {
  assert.ok(SRC.startsWith('/* jh-chart-dock-tech.js -- jh-reskin-skip'));
  assert.ok(SRC.includes('dp.add("tech", "Technical", function (sym, api, ok) { return render(sym, api, ok); }, "vis");'));
  assert.ok(SRC.includes('doc.getElementById("jh-dock-research-css")'), 'waits for the research tabs so it lands right after Visuals');
  assert.ok(DP.includes('s.src = "/jh-chart-dock-tech.js?v=4";'));
  assert.ok(DP.includes('s.src = "/jh-chart-dock-research.js?v=8";'));
  assert.ok(DESK.includes('/jh-chart-dock-plus.js?v=18"'));
  assert.ok(!/Math\.random/.test(SRC), 'real bars only');
});

test('indicator math: SMA, EMA, RSI and resampling', () => {
  assert.deepEqual(T.sma([1, 2, 3, 4, 5], 3), [null, null, 2, 3, 4]);
  const e = T.ema([1, 2, 3, 4, 5], 3); assert.equal(e[2], 2); assert.equal(e[3], 3); assert.equal(e[4], 4);
  const up = T.rsi(Array.from({ length: 30 }, (_, i) => i + 1)); assert.equal(up[29], 100);
  const w = T.resample(climb.slice(0, 10), 'W'); assert.equal(w.length, 2, 'two Monday-start weeks');
  assert.equal(w[0].close, climb[4].close);
  const q = T.resample(climb, 'Q'); assert.ok(q.length >= 30 && q.length <= 33);
});

test('trend runs 3M, 1M, 1W, 1D, biggest frame first, and reads up, down and sideways', () => {
  const a = T.analyze(climb, null, null), b = T.analyze(fall, null, null), c = T.analyze(flat, null, null);
  assert.equal(a.trend.map((x) => x.tf).join(','), '3M,1M,1W,1D');
  assert.equal(a.trend[0].t.dir, 'Ascending');
  assert.equal(b.trend[0].t.dir, 'Descending');
  assert.equal(c.trend[0].t.dir, 'Sideways');
});

test('moving averages 300 to 9 in his order with slopes; stacked in a clean climb', () => {
  const m = T.maTable(climb);
  assert.equal(m.rows.map((r) => r.n).join(','), '300,250,200,100,50,20,9');
  assert.equal(m.rows[0].above, true);
  assert.ok(m.rows[0].s20 > 0, '300-day rising');
  assert.equal(T.maTable(fall).rows[2].above, false);
});

test('RS rollover uses the RS pane rule: price near its high while the RS line falls', () => {
  // the stock keeps edging up while the S&P 500 runs faster after a big run
  const n = 400, stk = [], spx = [];
  for (let i = 0; i < n; i++) { stk.push(i < 300 ? 20 * Math.pow(1.006, i) : 20 * Math.pow(1.006, 300) * (1 + 0.0004 * (i - 300))); spx.push(i < 300 ? 100 : 100 * Math.pow(1.004, i - 300)); }
  const r = T.rsRead(series(stk), series(spx));
  assert.ok(r.flags.length >= 1, 'flagged');
  assert.equal(r.diverge, true);
  assert.ok(r.run > 1, 'after a huge run');
});

test('support and resistance, MACD, RSI, volatility, candles, runs', () => {
  const a = T.analyze(flat, null, null);
  assert.ok(a.sr.support.length + a.sr.resistance.length >= 1);
  assert.ok(Number.isFinite(a.macd.m) && Number.isFinite(a.rsi.v));
  assert.ok(a.vol.v20 > 0 && a.vol.atr > 0);
  assert.ok(['Wide (big candles)', 'Tight (small candles)', 'Normal'].includes(a.spread.word));
  assert.ok(T.analyze(climb, null, null).runs.fromLow52 > 0);
});

test('accumulation vs distribution from volume', () => {
  const cl = Array.from({ length: 300 }, (_, i) => 100 + 5 * Math.sin(i / 3));
  const acc = T.accDist(series(cl, (i) => (cl[i] > (cl[i - 1] || 0) ? 3e6 : 1e6)));
  const dis = T.accDist(series(cl, (i) => (cl[i] > (cl[i - 1] || 0) ? 1e6 : 3e6)));
  assert.equal(acc.word, 'Accumulation');
  assert.equal(dis.word, 'Distribution');
});

test('finds a double top and a head and shoulders', () => {
  const dt = [];
  for (let i = 0; i < 80; i++) dt.push(60 + i * 0.5);           // up to 100
  for (let i = 0; i < 20; i++) dt.push(100 - i);                 // down to 81
  for (let i = 0; i < 20; i++) dt.push(81 + i * 0.97);           // back to ~99.4
  for (let i = 0; i < 30; i++) dt.push(99.4 - i * 0.9);          // under the neckline
  const p = T.patterns(series(dt), { len: 250, k: 5, sep: 10, depth: 0.06 });
  assert.ok(p.some((x) => x.name === 'Double top' && /Confirmed/.test(x.status)), JSON.stringify(p));
  const hs = [];
  const leg = (a, b, n) => { for (let i = 0; i < n; i++) hs.push(a + (b - a) * i / n); };
  leg(60, 90, 30); leg(90, 80, 12); leg(80, 100, 15); leg(100, 80, 15); leg(80, 90, 12); leg(90, 70, 25);
  const q = T.patterns(series(hs), { len: 250, k: 5, sep: 10, depth: 0.06 });
  assert.ok(q.some((x) => x.name === 'Head and shoulders'), JSON.stringify(q));
});

test('weekly 10/40 with Weinstein stage, Fibonacci, Bollinger, Wyckoff and Livermore all present', () => {
  const a = T.analyze(climb, null, null);
  assert.ok(/Stage 2/.test(a.wk.stage));
  assert.equal(a.fib1.ret.length, 5); assert.equal(a.fib1.ext.length, 4);
  assert.ok(a.fib1.ext[1].v > a.fib1.hi, 'extension above the high in an up swing');
  assert.ok(a.bb.pctl >= 0 && a.bb.pctl <= 1);
  assert.ok(/Markup|Re-accumulation|Accumulation|Distribution|Trading|Transition/.test(a.wy.phase));
  assert.ok(/^Up|^Down|^Not clear/.test(a.lv.line));
  assert.ok(a.mv && a.mv.tests.length === 8);
});

test('spring and selling climax are found', () => {
  const cl = Array.from({ length: 120 }, (_, i) => 100 + 3 * Math.sin(i / 4));
  const b = series(cl);
  b[100].low = 95.5; b[100].close = 97.5; // pokes under the range low (~97) and closes back above it
  const w = T.wyckoff(b, null);
  assert.ok(w.events.some((e) => e.name === 'Spring'), JSON.stringify(w.events));
  const f = Array.from({ length: 120 }, (_, i) => (i < 90 ? 100 : 100 - (i - 89) * 1.2));
  const c = series(f, (i) => (i === 110 ? 9e6 : 1e6));
  c[110].low = c[110].close * 0.95; c[110].high = c[110].close * 1.03;
  assert.ok(T.wyckoff(c, null).events.some((e) => e.name === 'Selling climax'));
});

test('the drawn read follows his order and the comparison puts the S&P 500 first', () => {
  const a = T.analyze(climb, flat, { events: [{ time: climb[climb.length - 3].time, kind: 'sc', label: 'SC' }], board: { sc_date: '2026-11-01' } });
  const h = T.fullRead(null, 'TEST', a, 'me');
  const order = ['Change from a year ago', 'Trend · biggest', 'Moving averages', 'Golden cross and death cross', 'RS line against', '3-month support', 'MACD and RSI', 'Volatility and candle', 'Run up from the lows', 'Accumulation, distribution', 'Volume</h4>', 'Chart patterns', 'Weekly 10 and 40', 'Fibonacci', 'Wyckoff</h4>', 'Livermore</h4>', 'Bollinger bands'];
  let at = -1; order.forEach((k) => { const i = h.indexOf(k); assert.ok(i > at, k); at = i; });
  assert.ok(h.includes('the chart\'s volume scan (SC)'));
  assert.ok(h.includes('selling climax 2026-11-01'));
  const tb = T.table([{ t: 'SPY', what: 'S&P 500', role: 'spy', b: T.brief(T.analyze(flat, null, null)) }, { t: 'TEST', what: 'this stock', role: 'me', b: T.brief(a) }], 'TEST');
  assert.ok(tb.indexOf('SPY') < tb.indexOf('TEST'));
  assert.ok(tb.indexOf('<th>1 year</th><th>3M</th>') > 0, 'the year change is the first column');
  assert.ok(h.indexOf('Change from a year ago') < h.indexOf('Trend · biggest') && h.indexOf('<h4>Change from a year ago') === 0, 'the year change comes first');
  assert.ok(Number.isFinite(a.yr.chg) && Number.isFinite(a.yr.vs));
  assert.ok(tb.includes("data-dt='pick=TEST'"));
});

test('Visuals: whole history by default, zoom and hover data on every chart, Technical charts open on the last year', () => {
  assert.ok(RES.includes('visSpan: "all"'));
  assert.ok(RES.includes('if (saved && !saved.visAllV) { ST.visSpan = "all"; ST.visAllV = 1; }'), 'a shorter saved span opens as All once');
  const R = load(RES, 'JHDockResearch');
  const pts = Array.from({ length: 100 }, (_, i) => [1.6e9 + i * 86400, 10 + i]);
  const g = R.vcard('h', 'n', 'line', [[{ name: 'x', color: '#fff', pts }], {}], '', [pts[50][0], pts[99][0]]);
  assert.ok(/data-dr-lx='[^']+'/.test(g));
  assert.equal(R.VISlist[R.VISlist.length - 1].zoom[0], pts[50][0]);
  assert.ok(typeof R.etfFor === 'function' && typeof R.fundLeaders === 'function');
  assert.ok(SRC.includes('"dr-wide", yr)'), 'price chart opens zoomed on the last year, Reset zoom shows all');
});

test('golden and death cross: 50-day over or under the 200-day, last one dated', () => {
  const up = T.maTable(climb).cross, dn = T.maTable(fall).cross;
  assert.equal(up.golden, true); assert.equal(dn.golden, false);
  const v = Array.from({ length: 600 }, (_, i) => (i < 300 ? 200 - i * 0.3 : 110 + (i - 300) * 0.5));
  const x = T.maTable(series(v)).cross;
  assert.equal(x.last.golden, true);
  assert.ok(x.last.ago > 0 && x.last.ago < 300);
  assert.ok(T.table([{ t: 'A', what: '', role: 'me', b: T.brief(T.analyze(climb, null, null)) }], 'A').includes('>Golden<'));
});

test("technical read takes banked daily bars cleaned to one bar per New York trading day", () => {
  assert.ok(SRC.includes('"/data/warm/tv-bars/universe/US__"'));
  assert.ok(SRC.includes('dayBars(sym, A), dayBars("SPY", A)'));
  const day = 86400, base = Date.UTC(2026, 0, 5, 14, 30) / 1000; // Monday 09:30 New York
  const raw = [];
  for (let i = 0; i < 10; i++) raw.push({ time: base + i * day, open: 1, high: 1, low: 1, close: 10 + i, volume: 1 });
  raw.push({ time: Date.UTC(2026, 0, 7, 5, 0) / 1000, open: 1, high: 1, low: 1, close: 99, volume: 1 }); // stray midnight bar
  const out = T.sessions(raw);
  assert.equal(out.some((b) => b.close === 99), false);
  assert.equal(out.some((b) => [10 + 5, 10 + 6].includes(b.close)), false); // Saturday and Sunday dropped
  assert.equal(out.length, 8);
});

// Khalid, 2026-12-14 17:19 UTC: "after identifying the trend you should also identify the time that stock has spent of that trend for ex:
// Pumping for 3 weeks, dumping for 70 days etc , make the date in months and days when possible when not applicable use days"
test('trend age: how long in the present trend, months and days when a month or more, else days', () => {
  const d0 = Date.UTC(2026, 9, 3) / 1000;
  assert.equal(T.spanText(d0, Date.UTC(2026, 11, 13) / 1000), '2 months 10 days');
  assert.equal(T.spanText(d0, Date.UTC(2026, 9, 24) / 1000), '21 days');
  assert.equal(T.spanText(d0, Date.UTC(2026, 10, 3) / 1000), '1 month');
  assert.equal(T.shortAge({ text: '23 years 7 months 2 days', days: 8640 }), '23y 7m', 'years in the narrow table');
  assert.equal(T.shortAge({ text: '2 months 6 days', days: 66 }), '2m 6d');
  assert.equal(T.shortAge({ text: '29 days', days: 29 }), '29d');
  assert.equal(T.shortAge({ text: '4 years', days: 1461, longer: true }), '>4y');
  // 400 days down, then 300 days up: the daily uptrend started at the bottom
  const v = Array.from({ length: 700 }, (_, i) => (i < 400 ? 200 - i * 0.25 : 100 + (i - 400) * 0.3) * (1 + 0.01 * Math.sin(i / 3)));
  const d = series(v), g = T.trendAge(d, 21, 2, d, 1260);
  assert.equal(g.dir, 'Ascending');
  const lowAt = d.reduce((m, b, i) => (b.low < d[m].low ? i : m), 0);
  assert.ok(Math.abs((g.from - d[lowAt].time) / 86400) <= 10, 'starts near the bottom');
  assert.ok(/month/.test(g.text));
  const a = T.analyze(d, null, null);
  assert.ok(a.trend.every((x) => 'age' in x));
  assert.ok(T.fullRead(null, 'X', a, 'me').includes('For how long'));
  assert.ok(T.fullRead(null, 'X', a, 'me').includes('Rising for '));
});
