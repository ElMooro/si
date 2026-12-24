// 2026-12-24: Yahoo closes a currency's day where it opened and stamps it at midnight in London (src/currency-days.js).
const test = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const {pathToFileURL} = require('node:url');
const SRC = path.join(__dirname, '../cloudflare/workers/justhodl-data-proxy/src');
const load = f => import(pathToFileURL(path.join(SRC, f)));
const DAY = 86400, MON = Date.UTC(2026, 5, 1) / 1000;                      // Monday 1 June 2026, summer time in London

function week(n, flat = true) {                                          // weekdays, London midnights in summer: 23:00 UTC the day before
  const out = [];
  for (let d = 0, i = 0; i < n; d++) {
    const t = MON + d * DAY;
    if ([0, 6].includes(new Date(t * 1000).getUTCDay())) continue;
    const open = 1.1 + 0.003 * Math.sin(i);
    out.push({time: t - 3600, open, high: open + 0.004, low: open - 0.004, close: flat ? open : open + 0.003, value: null});
    i++;
  }
  return out;
}

test('a finished day closes where the next one opens, on its own date', async () => {
  const {currencyDays} = await load('currency-days.js');
  const raw = week(40), got = currencyDays(raw);
  assert.equal(got.length, raw.length);
  got.forEach((b, i) => {
    assert.ok(new Date(b.time * 1000).getUTCDay() >= 1 && new Date(b.time * 1000).getUTCDay() <= 5, 'no Sunday');
    assert.equal(b.time, raw[i].time + 3600);
    if (i < got.length - 1) assert.equal(b.close, raw[i + 1].open);
    assert.ok(b.high >= Math.max(b.open, b.close) && b.low <= Math.min(b.open, b.close));
  });
  assert.equal(got.at(-1).close, raw.at(-1).close, 'the newest bar keeps the live price');
  assert.equal(raw[0].time, MON - 3600, 'the input is not changed');
});

test('real closes, weekly bars, hours and long gaps are left alone', async () => {
  const {currencyDays} = await load('currency-days.js');
  const real = week(40, false);
  assert.deepEqual(currencyDays(real).map(b => b.close), real.map(b => b.close));
  for (const step of [3600, 7 * DAY, 30 * DAY]) { const rows = week(40).map((b, i) => ({...b, time: MON + i * step})); assert.equal(currencyDays(rows), rows); }
  const gap = week(40); gap.slice(20).forEach(b => { b.time += 10 * DAY; });
  assert.equal(currencyDays(gap)[19].close, gap[19].close);
});

test('both Yahoo readers of the data proxy use it for currencies and for nothing else', async () => {
  const {yahooResultToBars} = await load('warehouse-ohlc.js'), {yahooDayBars} = await load('stale-tail.js');
  const doc = symbol => { const r = week(40); return {chart: {result: [{meta: {symbol, gmtoffset: 0}, timestamp: r.map(b => b.time), indicators: {quote: [{open: r.map(b => b.open), high: r.map(b => b.high), low: r.map(b => b.low), close: r.map(b => b.close), volume: r.map(() => 0)}]}}]}}; };
  const next = week(40)[1].open;
  assert.equal(yahooResultToBars(doc('EURUSD=X'))[0].close, next);
  assert.equal(yahooDayBars(doc('EURUSD=X'))[0].close, next);
  assert.equal(yahooDayBars(doc('EURUSD=X'))[0].time, MON);
  assert.equal(yahooResultToBars(doc('^VIX'))[0].close, week(40)[0].close);
  assert.equal(yahooDayBars(doc('^VIX'))[0].time, MON - DAY);
});

test('Sydney and Wellington days carry their own date', async () => {
  const {yahooResultToBars} = await load('warehouse-ohlc.js');
  const open = Date.UTC(2026, 11, 13, 21) / 1000;                              // Monday 14 December, 10:00 in Auckland
  const ts = [0, 1, 2, 3, 4].map(i => open + i * DAY), one = ts.map(() => 5);
  const doc = zone => ({chart: {result: [{meta: {symbol: '^NZ50', exchangeTimezoneName: zone}, timestamp: ts, indicators: {quote: [{open: one, high: one, low: one, close: one, volume: one}]}}]}});
  assert.deepEqual(yahooResultToBars(doc('Pacific/Auckland')).map(b => b.time), [14, 15, 16, 17, 18].map(d => Date.UTC(2026, 11, d) / 1000));
  assert.deepEqual(yahooResultToBars(doc('America/New_York')).map(b => b.time), ts);
});
