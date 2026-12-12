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
  const db = p.find(x => x.id === 'dbottom');
  assert.ok(db, JSON.stringify(p));
  assert.strictEqual(db.state, 'confirmed');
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
  const mp = new MarketPulse({ proxy: 'P', fetchJson: async (u) => { asked.push(u); return ok ? doc : null; }, onChange: () => {} });
  const r = await mp.refresh();
  assert.ok(r.spx && r.us10y && r.dxy);
  assert.ok(asked.some(u => u.includes('symbol=%5EGSPC') && u.includes('nowarehouse=1')));
  assert.ok(asked.some(u => u.includes('symbol=SPY') && !u.includes('nowarehouse')));
  ok = false;
  assert.strictEqual(await mp.refresh(), r);
});
