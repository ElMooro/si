'use strict';
const test = require('node:test');
const assert = require('node:assert');
const T = require('../src/shared/technicals');
const { buildMarkets, MarketPulse } = require('../src/main/markets');

// Bars in the proxy's own shape ({time in unix seconds, open, high, low, close, value}), one per weekday.
const DAY = 86400;
function proxyBars(closes, start = Date.UTC(2024, 0, 1) / 1000, opens) {
  const out = []; let t = start;
  closes.forEach((c, i) => {
    while ([0, 6].includes(new Date(t * 1000).getUTCDay())) t += DAY;
    const o = opens ? opens[i] : c;
    out.push({ time: t, open: o, high: Math.max(o, c) * 1.002, low: Math.min(o, c) * 0.998, close: c, value: 1000 });
    t += DAY;
  });
  return { bars: out };
}
const line = (n, from, step) => Array.from({ length: n }, (_, i) => from + i * step);

test('barsOf reads the proxy shape, one bar per day, oldest first', () => {
  const b = T.barsOf({ bars: [{ time: 1700179200, close: 10 }, { time: 1700092800, close: 9 }, { time: 1700179200 + 3600, close: 11 }, { time: 1700265600, close: null }] });
  assert.strictEqual(b.length, 2);
  assert.deepStrictEqual(b.map(x => x.c), [9, 11]);
  assert.strictEqual(T.barsOf(null).length, 0);
});

test('periodChanges: day against the bar before, the rest against calendar spans; basis points for yields', () => {
  const b = T.barsOf(proxyBars(line(300, 100, 0.5)));
  const c = T.periodChanges(b, 'pct');
  const last = b[b.length - 1].c;
  assert.strictEqual(c.d, Math.round((last / b[b.length - 2].c - 1) * 10000) / 100);
  assert.ok(c.w > c.d && c.m > c.w && c.q > c.m && c.y > c.q);
  const y = T.barsOf(proxyBars(line(300, 4, 0.001)));
  assert.strictEqual(T.periodChanges(y, 'bp').d, 0); // 0.1 bp a day rounds to 0
  assert.ok(T.periodChanges(y, 'bp').y > 20);
  assert.deepStrictEqual(T.periodChanges(b.slice(0, 1)), {});
});

test('trend: bullish over a rising 200-day, bearish under a falling one, needs 220 bars', () => {
  assert.strictEqual(T.trend(T.barsOf(proxyBars(line(200, 100, 1)))), null);
  const up = T.trend(T.barsOf(proxyBars(line(260, 100, 1))));
  assert.strictEqual(up.label, 'Bullish'); assert.ok(up.vs200 > 0 && up.rising200);
  const dn = T.trend(T.barsOf(proxyBars(line(260, 400, -1))));
  assert.strictEqual(dn.label, 'Bearish');
  const flat = T.trend(T.barsOf(proxyBars(line(260, 100, 0).map((v, i) => v + (i % 2 ? 1 : -1)))));
  assert.strictEqual(flat.label, 'Sideways');
});

test('lastCross finds a death cross after a long rise turns down', () => {
  const xs = line(260, 100, 1).concat(line(140, 359, -1.5));
  const b = T.barsOf(proxyBars(xs));
  const c = T.lastCross(b);
  assert.strictEqual(c.kind, 'death');
  assert.ok(c.barsAgo > 0 && c.barsAgo < 140 && /^\d{4}-\d\d-\d\d$/.test(c.date));
});

test('reversalSigns: a drop after a long rise shows the drawdown and the move under the 20-day', () => {
  const xs = line(260, 100, 1).concat([330]);
  const ids = T.reversalSigns(T.barsOf(proxyBars(xs))).map(s => s.id);
  assert.ok(ids.includes('rsi') && ids.includes('ma20') && ids.includes('drawdown'), ids.join());
});

test('candles: bigger green bodies win', () => {
  const xs = line(20, 100, 0), opens = xs.map((c, i) => (i % 2 ? c * 1.005 : c * 0.98));
  const k = T.candles(T.barsOf(proxyBars(xs, undefined, opens)));
  assert.strictEqual(k.green, 10); assert.strictEqual(k.red, 10);
  assert.strictEqual(k.winner, 'green');
  assert.strictEqual(T.candles([]), null);
});

test('patterns: a double bottom on two equal lows is seen and confirmed above its neckline', () => {
  const xs = [].concat(line(30, 120, -1), line(15, 90, 1.5), line(15, 112, -1.45), line(30, 90.3, 1));
  const p = T.patterns(T.barsOf(proxyBars(xs)));
  const db = p.find(x => x.id === 'db');
  assert.ok(db, JSON.stringify(p));
  assert.strictEqual(db.state, 'confirmed');
  assert.strictEqual(db.tone, 'good');
  assert.ok(db.level > 105 && db.level < 115, String(db.level));
  assert.ok(db.target > db.level && db.reachPct > 0 && /target/.test(db.text), JSON.stringify(db));
});

test('volatility gives a 20-day annualised figure and its place in the year', () => {
  const xs = line(300, 100, 0).map((v, i) => v * (1 + (i % 2 ? 0.01 : -0.01)));
  const v = T.volatility(T.barsOf(proxyBars(xs)));
  assert.ok(v.vol20 > 25 && v.vol20 < 40, String(v.vol20));
  assert.ok(v.pctOfYear >= 0 && v.pctOfYear <= 100);
});

test('fearGreed: five inputs ranked in their own year; a calm rising market reads as greed', () => {
  const n = 400;
  const spx = proxyBars(line(n, 3000, 5).map((v, i) => v + Math.sin(i / 9) * 30));
  const vix = proxyBars(line(n, 30, -0.04));
  const spy = proxyBars(line(n, 300, 0.6)), tlt = proxyBars(line(n, 100, -0.02));
  const hyg = proxyBars(line(n, 70, 0.03)), ief = proxyBars(line(n, 95, 0));
  const fg = T.fearGreed({ spx: T.barsOf(spx), vix: T.barsOf(vix), spy: T.barsOf(spy), tlt: T.barsOf(tlt), hyg: T.barsOf(hyg), ief: T.barsOf(ief) });
  assert.ok(fg.value >= 0 && fg.value <= 100);
  assert.strictEqual(fg.parts.length, 5);
  assert.strictEqual(fg.label, T.fgLabel(fg.value));
  assert.ok(fg.weekAgo != null && fg.monthAgo != null);
  assert.strictEqual(T.fearGreed({ spx: T.barsOf(spx).slice(0, 100) }), null);
  // with only the S&P 500 there are two inputs, fewer than three: no reading
  assert.strictEqual(T.fearGreed({ spx: T.barsOf(spx) }), null);
});

test('buildMarkets: S&P 500 first with trend and signs, the 10-year in bp (TNX read as a yield), the dollar in %', () => {
  const bars = {
    spx: T.barsOf(proxyBars(line(300, 5000, 4))),
    us10y: T.barsOf(proxyBars(line(300, 40, 0.01))), // quoted ten times the yield
    dxy: T.barsOf(proxyBars(line(300, 105, -0.01))),
  };
  const m = buildMarkets(bars, 1);
  assert.strictEqual(m.spx.chart, 'SPX');
  assert.strictEqual(m.spx.trend.label, 'Bullish');
  assert.ok(m.spx.chg.d > 0 && Array.isArray(m.spx.signs));
  assert.ok(m.us10y.last > 4 && m.us10y.last < 8, String(m.us10y.last));
  assert.ok(Number.isInteger(m.us10y.chg.y));
  assert.ok(m.dxy.chg.y < 0);
  assert.strictEqual(m.fg, null);
});

test('MarketPulse asks the proxy for every series and keeps the last good reading', async () => {
  const asked = [];
  const doc = proxyBars(line(300, 100, 1));
  let ok = true;
  const mp = new MarketPulse({ proxy: 'P', retryMs: 0, fetchJson: async (u) => { asked.push(u); return ok ? doc : null; }, onChange: () => {} });
  const r = await mp.refresh();
  assert.ok(r.spx && r.us10y && r.dxy);
  assert.ok(asked.some(u => u.includes('symbol=%5EGSPC') && u.includes('nowarehouse=1')));
  assert.ok(asked.some(u => u.includes('symbol=SPY') && !u.includes('nowarehouse')));
  ok = false;
  assert.strictEqual(await mp.refresh(), r);
});

test('Watch rates: 1-month, 4-week bill and 2-year from FRED through the proxy, 30-year from ^TYX', async () => {
  const { fredBars, FRED_RATES } = require('../src/main/markets');
  const obs = { obs: Array.from({ length: 300 }, (_, i) => [new Date(Date.UTC(2025, 0, 1) + i * 86400000).toISOString().slice(0, 10), 3.5 + i * 0.001]).concat([['2026-01-01', null]]) };
  const fb = fredBars(obs);
  assert.strictEqual(fb.length, 300);
  const asked = [];
  const mp = new MarketPulse({ proxy: 'P', fetchJson: async (u) => { asked.push(u); return u.includes('/series?') ? obs : proxyBars(line(300, 45, 0.01)); }, onChange: () => {} });
  const r = await mp.refresh();
  for (const k of Object.keys(FRED_RATES)) {
    assert.ok(asked.some(u => u.includes('/series?id=fred%3A' + FRED_RATES[k][0])), k);
    assert.ok(r.rates[k] && Math.abs(r.rates[k].last - 3.799) < 1e-9, k);
    assert.strictEqual(typeof r.rates[k].chg.m, 'number');
  }
  assert.ok(asked.some(u => u.includes('symbol=%5ETYX')));
  assert.ok(r.rates.us30y && r.rates.us30y.last < 20, '30-year read as a yield in percent');
  assert.strictEqual(r.rates.us2y.chart, 'US02Y');
});

test('MarketPulse tries a failed series again and keeps its last good bars so the Fed balance sheet row stays', async () => {
  const wk = (n) => ({ obs: Array.from({ length: n }, (_, i) => [new Date(Date.UTC(2024, 0, 3) + i * 7 * 86400000).toISOString().slice(0, 10), 7e6 - i * 1000]) });
  let walclFails = 1, calls = 0;
  const mp = new MarketPulse({ proxy: 'P', retryMs: 0, onChange: () => {}, fetchJson: async (u) => {
    if (u.includes('fred%3AWALCL')) { calls++; if (walclFails-- > 0) throw new Error('timeout'); return wk(120); }
    return u.includes('/series?') ? wk(120) : proxyBars(line(300, 45, 0.01));
  } });
  const r1 = await mp.refresh();
  assert.strictEqual(calls, 2, 'one failed WALCL fetch is tried again');
  assert.ok(r1.fedBalance && r1.fedBalance.name === 'Fed balance sheet');
  walclFails = 2;
  const r2 = await mp.refresh();
  assert.ok(r2.fedBalance && r2.fedBalance.last === r1.fedBalance.last, 'two failures keep the last good reading');
});

test('S&P 500 yield is its earnings yield and flashes once a Treasury yield in Watch reaches it', () => {
  const { spxYield } = require('../src/main/markets');
  const doc = { as_of: '2026-12-11', sp500: { agg: { pe: 23.2, as_of: '2026-12-11' } } };
  const calm = spxYield(doc, { us1m: { name: 'US 1-month', last: 3.6 }, us10y: { name: 'US 10-year', last: 4.15 } });
  assert.strictEqual(calm.last, 4.31);
  assert.strictEqual(calm.flash, false);
  assert.strictEqual(calm.closest.key, 'us10y');
  assert.strictEqual(calm.gap, 16);
  const hot = spxYield(doc, { us10y: { name: 'US 10-year', last: 4.15 }, us30y: { name: 'US 30-year', last: 4.72 }, hy: { name: 'Junk bond yield', last: 7.1 } });
  assert.strictEqual(hot.flash, true);
  assert.deepStrictEqual(hot.matched.map(m => m.key), ['us30y'], 'junk bonds are not a Treasury');
  assert.strictEqual(hot.matched[0].over, 41);
  assert.strictEqual(spxYield({ sp500: { agg: { pe: null } } }, {}), null);
  assert.strictEqual(spxYield(null, {}), null);
});

test('Watch draws the S&P 500 yield above the 10-year and the junk bond yield under the 30-year', () => {
  const src = require('fs').readFileSync(require('path').join(__dirname, '..', 'src', 'renderer', 'shell.js'), 'utf8').replace(/\r\n/g, '\n');
  const i = src.indexOf('spxYieldHtml(M.spxYield)'), j = src.indexOf("mkRow('US 10-year'"), k = src.indexOf('mkRow(R.us30y.name'), l = src.indexOf('mkRow(R.hy.name');
  assert.ok(i > 0 && i < j && j < k && k < l);
  assert.ok(/y\.flash \? ' wflash wf3 mkfl'/.test(src));
});

test('Fed balance sheet: year change in % and billions, and whether it is speeding up or slowing', () => {
  const { fedBalance } = require('../src/main/markets');
  const t0 = Date.UTC(2024, 0, 3);
  // 8,000,000 ($ millions) shrinking 0.2% a week, then 0.05% a week for the last 13 weeks.
  const bars = []; let v = 8000000;
  for (let i = 0; i < 120; i++) { bars.push({ t: t0 + i * 7 * 86400000, c: v }); v *= i >= 107 ? 0.9995 : 0.998; }
  const f = fedBalance(bars);
  assert.ok(f.yoyB < 0 && f.yoyPct < 0);
  assert.strictEqual(f.pace, 'shrinking slower');
  assert.strictEqual(f.chart, 'FRED:WALCL');
  assert.strictEqual(fedBalance(bars.slice(0, 20)), null);
});

test("Banks' Fed borrowing flashes only on a rise that is both fast and big (Khalid 2026-12-14)", () => {
  const { fedLending, lendingBand } = require('../src/main/markets');
  const t0 = Date.UTC(2022, 5, 1), wk = 7 * 86400000;
  const calm = []; for (let i = 0; i < 60; i++) calm.push({ t: t0 + i * wk, c: 9000 });
  const f = fedLending(calm);
  assert.strictEqual(f.band, 'CALM'); assert.strictEqual(f.flash, 0); assert.strictEqual(f.last, 9); assert.strictEqual(f.chart, 'FRED:WLCFLL');
  const hot = calm.slice(0, 50).concat([0, 1, 2].map(i => ({ t: t0 + (50 + i) * wk, c: 9000 + 120000 * (i + 1) })));
  const g = fedLending(hot);
  assert.strictEqual(g.band, 'CRISIS'); assert.strictEqual(g.flash, 4); assert.ok(/exponential/.test(g.why));
  assert.strictEqual(lendingBand(10, 2), 'CALM');
  assert.strictEqual(lendingBand(1.6, 6), 'WATCH');
  assert.strictEqual(lendingBand(2.5, 435), 'CRISIS');
  assert.strictEqual(fedLending(calm.slice(0, 10)), null);
});

test('SOFR flashes on a spike the Fed did not make and names the closest past squeeze', () => {
  const { sofrRead, squeezeName } = require('../src/main/markets');
  const day = (s) => Date.parse(s + 'T00:00:00Z');
  const sofr = [];
  const top = [{ t: day('2019-01-01'), c: 2.25 }];
  for (let d = day('2019-08-01'); d <= day('2019-11-29'); d += 86400000) {
    const s = new Date(d).toISOString().slice(0, 10);
    sofr.push({ t: d, c: s === '2019-09-17' ? 5.25 : 2.2 });
  }
  const calm = sofrRead(sofr, top, []);
  assert.strictEqual(calm.flash, 0);
  assert.strictEqual(calm.episodes[0].day, '2019-09-17');
  assert.match(calm.episodes[0].name, /September 2019 repo squeeze/);
  assert.ok(calm.episodes[0].jump >= 280);
  const spike = sofr.concat([{ t: day('2019-12-02'), c: 2.2 }, { t: day('2019-12-03'), c: 3.4 }]);
  const hot = sofrRead(spike, top, []);
  assert.ok(hot.flash >= 3, 'a 120 bp jump above the range flashes fast');
  assert.match(hot.why, /September 2019 repo squeeze/);
  // A Fed hike is not a spike: SOFR up 25 bp the day the range moves up 25 bp.
  const hike = sofr.concat([{ t: day('2019-12-02'), c: 2.45 }]);
  assert.strictEqual(sofrRead(hike, top.concat([{ t: day('2019-12-02'), c: 2.5 }]), []).flash, 0);
  assert.match(squeezeName('2018-12-31'), /year-end/);
});
