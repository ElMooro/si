// The chart's proxy without Massive (Khalid, 2026-12-01: "The chart's proxy" - step 3 of covering Massive).
// /quotes, /ohlc and /poly ask Massive as before; only when it refuses (HTTP 401 / 402 / 403) or env.MASSIVE_MODE is
// "off" are they answered from FMP in Massive's own shape (cloudflare/workers/justhodl-data-proxy/src/massive-standin.js).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const {pathToFileURL} = require('node:url');
const SRC = path.join(__dirname, '../cloudflare/workers/justhodl-data-proxy/src');
const workerURL = pathToFileURL(path.join(SRC, 'index.js'));
const moduleURL = pathToFileURL(path.join(SRC, 'massive-standin.js'));

const QUOTES = [
  {symbol: 'AAPL', price: 351.19, open: 350.935, dayHigh: 351.72, dayLow: 348.45, previousClose: 354, volume: 38431177, change: -2.81, changePercentage: -0.79379, timestamp: 1796158801, name: 'Apple'},
  {symbol: 'BRK-B', price: 573.72, open: 574.09, dayHigh: 577.73, dayLow: 573.72, previousClose: 574.12, volume: 3573947, timestamp: 1796158801},
];
const DAILY = [];                                   // FMP's own order: newest first
for (let i = 0; i < 120; i++) {
  const d = new Date(Date.UTC(2026, 11, 1) - i * 86400000);
  if ([0, 6].includes(d.getUTCDay())) continue;
  DAILY.push({symbol: 'AAPL', date: d.toISOString().slice(0, 10), open: 200 - i, high: 202 - i, low: 199 - i, close: 201 - i, volume: 1000 + i, vwap: 200 - i});
}
const FIVE = ['2026-12-01 09:30:00', '2026-12-01 09:35:00', '2026-12-01 09:40:00', '2026-12-01 09:45:00'].map((date, i) => ({date, open: 10 + i, high: 12 + i, low: 9 + i, close: 11 + i, volume: 100 + i}));

function fmpAnswer(u) {
  const p = u.pathname.replace('/stable/', ''), q = u.searchParams;
  assert.equal(q.get('apikey'), 'fmpfixture');
  if (p === 'batch-quote') return QUOTES.filter(x => q.get('symbols').split(',').includes(x.symbol));
  if (p === 'historical-price-eod/full') return DAILY.filter(x => x.date >= q.get('from') && x.date <= q.get('to'));
  if (p === 'historical-chart/5min') return q.get('to') >= '2026-12-01' && q.get('from') <= '2026-12-01' ? [...FIVE].reverse() : [];
  if (p === 'profile') return [{symbol: 'AAPL', companyName: 'Apple Inc.', marketCap: 5.2e12, description: 'Makes phones.', website: 'https://www.apple.com', ipoDate: '1980-12-12', exchange: 'NASDAQ',
    industry: 'Consumer Electronics', fullTimeEmployees: '164000', currency: 'USD', isEtf: false, isActivelyTrading: true, cusip: 'NEVER-PASSED-ON', isin: 'NEVER-PASSED-ON', cik: 'NEVER-PASSED-ON', image: 'https://logo.example/x.png'}];
  if (p === 'dividends') return [{symbol: 'AAPL', date: '2026-11-10', recordDate: '2026-11-10', paymentDate: '2026-11-13', declarationDate: '2026-10-30', dividend: 0.27, adjDividend: 0.27, frequency: 'Quarterly', yield: 0.3}];
  if (p === 'splits') return [{symbol: 'AAPL', date: '2020-08-31', numerator: 4, denominator: 1, splitType: 'stock-split'}];
  if (p === 'news/stock') return [{symbol: 'AAPL', publishedDate: '2026-12-01 16:31:00', publisher: 'Example Wire', title: 'A headline', site: 'example.com', text: 'A summary.', url: 'https://example.com/a', image: 'https://img.example/a.jpg'}];
  if (p === 'stock-peers') return [{symbol: 'MSFT', companyName: 'Microsoft'}, {symbol: '002241.SZ', companyName: 'Listed elsewhere'}, {symbol: 'BRK-B', companyName: 'Berkshire'}];
  return [];
}

// The proxy asks for "the last N days" counted from today, and the answers above are dated 1 December 2026: so the clock
// is held at the day after for every request. (Left to the real clock, this file stopped the site's pipeline at midnight
// UTC on 7 December 2026, when a five-day window no longer reached the fixture's bars.)
const HELD_AT = Date.UTC(2026, 11, 2, 15, 0);
const RealDate = Date;
class HeldDate extends RealDate {
  constructor(...a) { if (a.length) super(...a); else super(HELD_AT); }
  static now() { return HELD_AT; }
}

async function ask(route, {massive = 200, env = {}, body, cache} = {}) {
  const calls = [], pending = [], asked = [];
  const original = global.fetch;
  global.Date = HeldDate;
  global.caches = {default: cache || {match: async () => null, put: async () => {}}};
  global.fetch = async input => {
    const u = new URL(typeof input === 'string' ? input : input.url);
    calls.push(u.hostname + u.pathname);
    asked.push(u.hostname + u.pathname + u.search.replace(/([?&]api_?key=)[^&]*/i, '$1K'));
    if (u.hostname.endsWith('.amazonaws.com')) return Response.json({url: 'https://bank.example'});
    if (u.hostname === 'bank.example') return Response.json({warehouse_empty: true, bars: []});
    if (u.hostname === 'api.polygon.io' || u.hostname === 'api.massive.com') {
      if (massive !== 200) return Response.json({status: 'NOT_AUTHORIZED', message: 'closed'}, {status: massive});
      return Response.json(body || {tickers: [{ticker: 'AAPL', day: {c: 1, v: 2}, prevDay: {c: 1}, lastTrade: {p: 9}}], results: [{t: 1700000000000, o: 1, h: 2, l: 1, c: 2, v: 5}], status: 'OK'});
    }
    if (u.hostname === 'financialmodelingprep.com') return Response.json(fmpAnswer(u));
    throw new Error('not expected: ' + u.hostname);
  };
  try {
    const worker = (await import(workerURL)).default;
    const response = await worker.fetch(new Request('https://worker.example' + route), {POLYGON_KEY: 'fixture', FMP_KEY: 'fmpfixture', ...env}, {waitUntil: p => { pending.push(p); }});
    const text = await response.text();
    await Promise.all(pending);
    return {status: response.status, doc: JSON.parse(text), text, calls, asked};
  } finally { global.Date = RealDate; global.fetch = original; }
}

test('New York\'s clock, a share class and the interval a request is built from', async () => {
  const M = await import(moduleURL);
  assert.equal(M.newYorkEpoch('2026-12-01'), Date.UTC(2026, 11, 1, 5) / 1000);
  assert.equal(M.newYorkEpoch('2026-07-01'), Date.UTC(2026, 6, 1, 4) / 1000);
  assert.equal(M.newYorkEpoch('2026-12-01 09:30:00'), Date.UTC(2026, 11, 1, 14, 30) / 1000);
  assert.equal(M.newYorkEpoch('not a date'), null);
  assert.equal(M.fmpSymbol('brk.b'), 'BRK-B');
  assert.deepEqual([M.intervalFor('minute', 1), M.intervalFor('minute', 5), M.intervalFor('minute', 10), M.intervalFor('minute', 15), M.intervalFor('minute', 60), M.intervalFor('hour', 1), M.intervalFor('hour', 4), M.intervalFor('day', 1)],
    [['1min', 1], ['5min', 5], ['5min', 5], ['15min', 15], ['30min', 30], ['1hour', 1], ['4hour', 4], null]);
  assert.equal(M.refused(403) && M.refused(401) && M.refused(402), true);
  assert.equal(M.refused(429) || M.refused(500) || M.refused(200) || M.refused(404), false);
  assert.equal(M.massiveOff({MASSIVE_MODE: 'OFF'}), true);
  assert.equal(M.massiveOff({}) || M.massiveOff({MASSIVE_MODE: 'auto'}), false);
});

test('while Massive answers, /quotes is Massive\'s answer and FMP is not asked', async () => {
  const r = await ask('/quotes?tickers=AAPL');
  assert.equal(r.doc.tickers.AAPL.price, 9);
  assert.deepEqual(r.calls, ['api.polygon.io/v2/snapshot/locale/us/markets/stocks/tickers']);
});

test('when Massive refuses, /quotes is FMP\'s quotes in the same shape, under the names that were asked', async () => {
  for (const status of [401, 402, 403]) {
    const r = await ask('/quotes?tickers=AAPL,BRK.B,NOPE', {massive: status});
    assert.deepEqual(r.calls, ['api.polygon.io/v2/snapshot/locale/us/markets/stocks/tickers', 'financialmodelingprep.com/stable/batch-quote']);
    assert.deepEqual(Object.keys(r.doc.tickers).sort(), ['AAPL', 'BRK.B']);
    const a = r.doc.tickers.AAPL;
    assert.equal(a.price, 351.19); assert.equal(a.prevClose, 354); assert.equal(a.open, 350.935); assert.equal(a.high, 351.72); assert.equal(a.low, 348.45);
    assert.equal(a.volume, 38431177); assert.equal(a.dayClose, 351.19); assert.equal(a.lastTradeTs, 1796158801000); assert.equal(a.updatedTs, 1796158801000);
    assert.ok(Math.abs(a.change + 2.81) < 1e-9 && Math.abs(a.changePct + 0.79379) < 1e-3);
    assert.ok(!r.text.includes('fmpfixture') && !r.text.includes('fixture'));
  }
});

test('another failure of Massive\'s is not a refusal: FMP is not asked', async () => {
  for (const status of [429, 500]) {
    const r = await ask('/quotes?tickers=AAPL', {massive: status});
    assert.deepEqual(r.calls, ['api.polygon.io/v2/snapshot/locale/us/markets/stocks/tickers']);
    assert.deepEqual(r.doc.tickers, {});
  }
});

test('switched off, Massive is never asked', async () => {
  const r = await ask('/quotes?tickers=AAPL', {env: {MASSIVE_MODE: 'off'}});
  assert.deepEqual(r.calls, ['financialmodelingprep.com/stable/batch-quote']);
  assert.equal(r.doc.tickers.AAPL.price, 351.19);
  const o = await ask('/ohlc?ticker=AAPL&span=day&days=30', {env: {MASSIVE_MODE: 'off'}});
  assert.ok(!o.calls.some(c => c.includes('polygon.io') || c.includes('massive.com')));
  assert.equal(o.doc.source, 'polygon stand-in: fmp (warehouse empty)');
});

test('a rehearsal is one request with Massive off, and only a holder of FMP\'s key can ask for it', async () => {
  const token = crypto.createHash('sha256').update('massive-off:fmpfixture').digest('hex');
  let r = await ask('/quotes?tickers=AAPL&rehearse=' + token);
  assert.deepEqual(r.calls, ['financialmodelingprep.com/stable/batch-quote']); assert.equal(r.doc.tickers.AAPL.price, 351.19);
  r = await ask('/ohlc?ticker=AAPL&span=minute&mult=5&days=5&rehearse=' + token);
  assert.equal(r.doc.source, 'polygon stand-in: fmp (warehouse empty)'); assert.ok(!r.calls.some(c => c.includes('polygon.io')));
  for (const bad of [token.replace(/.$/, token.endsWith('0') ? '1' : '0'), 'off', '1', crypto.createHash('sha256').update('massive-off:another-key').digest('hex')]) {
    r = await ask('/quotes?tickers=AAPL&rehearse=' + bad);
    assert.deepEqual(r.calls, ['api.polygon.io/v2/snapshot/locale/us/markets/stocks/tickers'], 'a wrong proof changes nothing');
    assert.equal(r.doc.tickers.AAPL.price, 9);
  }
  r = await ask('/quotes?tickers=AAPL&rehearse=' + crypto.createHash('sha256').update('massive-off:').digest('hex'), {env: {FMP_KEY: ''}});
  assert.deepEqual(r.calls, ['api.polygon.io/v2/snapshot/locale/us/markets/stocks/tickers'], 'no key held, no rehearsal');
  assert.ok(!r.text.includes(token));
});

test('a rehearsal keeps a shelf of its own in the Worker\'s cache: it reads no visitor\'s answer and leaves none for a visitor', async () => {
  /* Seen live on 2026-12-02: the rehearsal's answers sat under the visitors' cache keys for up to five minutes, and the plain look that followed was handed them. */
  const token = crypto.createHash('sha256').update('massive-off:fmpfixture').digest('hex');
  const shelf = new Map();
  const cache = {match: async k => (shelf.has(k.url) ? new Response(shelf.get(k.url)) : null), put: async (k, r) => { shelf.set(k.url, await r.text()); }};
  const routes = ['/quotes?tickers=AAPL', '/ohlc?ticker=AAPL&span=minute&mult=5&days=5', '/poly/tech?ticker=AAPL'];
  const outside = c => c.includes('polygon.io') || c.includes('massive.com') || c.includes('financialmodelingprep.com');
  for (const route of routes) { const r = await ask(route, {cache}); assert.ok(r.calls.some(c => c.includes('polygon.io') || c.includes('massive.com')), route); }
  const visitors = [...shelf.keys()];
  assert.equal(visitors.length, 3); assert.ok(visitors.every(k => !k.includes('massive-off/')));
  for (const route of routes) {                        // the rehearsal: not handed the visitor's answer, FMP is asked, Massive is not
    const r = await ask(route + '&rehearse=' + token, {cache});
    assert.ok(r.calls.some(c => c.includes('financialmodelingprep.com')), route); assert.ok(!r.calls.some(c => c.includes('polygon.io') || c.includes('massive.com')), route);
  }
  const mine = [...shelf.keys()].filter(k => !visitors.includes(k));
  assert.equal(mine.length, 3); assert.ok(mine.every(k => /^https:\/\/(quotes|ohlc|poly)\.cache\/massive-off\//.test(k)), JSON.stringify(mine));
  for (const route of routes) {                        // a visitor afterwards: Massive's answer from the visitors' shelf, no provider asked, nothing of the rehearsal's
    const r = await ask(route, {cache});
    assert.ok(!r.calls.some(outside), route); assert.ok(!r.text.includes('stand-in') && !r.text.includes('stand_in'), route);
  }
  let r = await ask(routes[0] + '&rehearse=' + token, {cache});   // and the rehearsal reads its own shelf the second time
  assert.ok(!r.calls.some(outside)); assert.equal(r.doc.tickers.AAPL.price, 351.19);
  r = await ask(routes[1] + '&rehearse=wrong', {cache});          // a wrong proof is an ordinary visitor
  assert.equal(r.doc.source, 'polygon (warehouse empty)');
  assert.equal(shelf.size, 6);
});

test('/ohlc: Massive\'s bars while it answers, FMP\'s daily bars on New York\'s midnight when it refuses', async () => {
  let r = await ask('/ohlc?ticker=AAPL&span=day&days=30');
  assert.equal(r.doc.source, 'polygon (warehouse empty)'); assert.equal(r.doc.count, 1);
  assert.ok(!r.calls.some(c => c.startsWith('financialmodelingprep.com')));
  r = await ask('/ohlc?ticker=AAPL&span=day&days=4000', {massive: 403});
  assert.equal(r.doc.source, 'polygon stand-in: fmp (warehouse empty)'); assert.equal(r.doc.count, DAILY.length);
  const last = r.doc.bars[r.doc.bars.length - 1], first = r.doc.bars[0];
  assert.deepEqual(last, {time: Date.UTC(2026, 11, 1, 5) / 1000, open: 200, high: 202, low: 199, close: 201, value: 1000});
  assert.ok(first.time < last.time && r.doc.bars.every((b, i) => !i || b.time > r.doc.bars[i - 1].time), 'oldest first');
  assert.equal(r.calls.filter(c => c === 'financialmodelingprep.com/stable/historical-price-eod/full').length, 1);
  r = await ask('/ohlc?ticker=AAPL&span=week&days=4000', {massive: 403});
  assert.ok(r.doc.count > 15 && r.doc.count < DAILY.length / 4, 'weeks are formed from FMP\'s days');
});

test('/ohlc: Massive is asked for bars finer than a day newest-first, and the answer is turned round', async () => {
  /* ops 7149: asked oldest-first with limit=50000 (counted in base bars), the 1h window ended 629 days before today. */
  const t0 = 1796140800000, hour = 3600000;
  const newestFirst = {status: 'OK', next_url: 'https://api.polygon.io/v2/aggs/more', results: [3, 2, 1, 0].map(i => ({t: t0 + i * hour, o: 10 + i, h: 12 + i, l: 9 + i, c: 11 + i, v: 100 + i}))};
  let r = await ask('/ohlc?ticker=AAPL&span=hour&mult=1&days=730', {body: newestFirst});
  const massive = r.asked.filter(x => x.startsWith('api.polygon.io'));
  assert.equal(massive.length, 1); assert.ok(massive[0].includes('/range/1/hour/') && massive[0].includes('&sort=desc&') && massive[0].includes('limit=50000'), massive[0]);
  assert.equal(r.doc.source, 'polygon (warehouse empty)');
  assert.deepEqual(r.doc.bars.map(b => b.time), [1, 2, 3].map(i => (t0 + i * hour) / 1000), 'in time order, and the oldest bar of a cut answer (it may be a part of one) is left out');
  assert.equal(r.doc.bars[2].close, 14);
  r = await ask('/ohlc?ticker=AAPL&span=minute&mult=5&days=30', {body: {status: 'OK', results: newestFirst.results}});
  assert.ok(r.asked.some(x => x.includes('/range/5/minute/') && x.includes('&sort=desc&')));
  assert.equal(r.doc.bars.length, 4, 'an answer that was not cut keeps every bar'); assert.ok(r.doc.bars[0].time < r.doc.bars[3].time);
  r = await ask('/ohlc?ticker=XYZQ&span=day&mult=1&days=400', {body: {status: 'OK', results: [...newestFirst.results].reverse()}});
  const day = r.asked.filter(x => x.startsWith('api.polygon.io'));
  assert.ok(day.length === 1 && day[0].includes('&sort=asc&'), 'daily bars are asked as before'); assert.ok(r.doc.bars[0].time < r.doc.bars[3].time);
  r = await ask('/ohlc?ticker=AAPL&span=hour&mult=1&days=730', {massive: 403});
  assert.equal(r.doc.source, 'polygon stand-in: fmp (warehouse empty)', 'a refusal is still answered by the stand-in');
});

test('/ohlc: bars finer than a day come from FMP\'s own interval, New York\'s clock, and a multiple is formed from it', async () => {
  let r = await ask('/ohlc?ticker=AAPL&span=minute&mult=5&days=5', {massive: 403});
  assert.equal(r.doc.source, 'polygon stand-in: fmp (warehouse empty)'); assert.equal(r.doc.count, 4);
  assert.deepEqual(r.doc.bars[0], {time: Date.UTC(2026, 11, 1, 14, 30) / 1000, open: 10, high: 12, low: 9, close: 11, value: 100});
  assert.ok(r.calls.includes('financialmodelingprep.com/stable/historical-chart/5min'));
  r = await ask('/ohlc?ticker=AAPL&span=minute&mult=10&days=5', {massive: 403});
  assert.equal(r.doc.count, 2);
  assert.deepEqual(r.doc.bars[0], {time: Date.UTC(2026, 11, 1, 14, 30) / 1000, open: 10, high: 13, low: 9, close: 12, value: 201});
});

test('the forming tail is today\'s bar from FMP\'s quote', async () => {
  const M = await import(moduleURL);
  const original = global.fetch;
  global.fetch = async input => Response.json(fmpAnswer(new URL(typeof input === 'string' ? input : input.url)));
  try {
    const got = await M.standInBars({ticker: 'AAPL', mult: 1, span: 'day', from: '2026-11-30', to: '2026-12-01', tail: true}, {FMP_KEY: 'fmpfixture'});
    assert.deepEqual(got.results, [{t: Date.UTC(2026, 11, 1, 5), o: 350.935, h: 351.72, l: 348.45, c: 351.19, v: 38431177}]);
    assert.equal(await M.standInBars({ticker: 'NOPE', mult: 1, span: 'day', from: 'a', to: 'b', tail: true}, {FMP_KEY: 'fmpfixture'}), null);
    assert.equal(await M.standInBars({ticker: 'AAPL', mult: 1, span: 'day', from: '2026-11-01', to: '2026-12-01'}, {}), null, 'no key, no answer');
  } finally { global.fetch = original; }
});

test('/poly/ref: the chart\'s panels are answered in Massive\'s shape, with no identifier and no logo', async () => {
  const r = await ask('/poly/ref?ticker=AAPL', {massive: 403});
  assert.equal(r.status, 200);
  const d = r.doc.tickerDetail.results;
  assert.equal(d.name, 'Apple Inc.'); assert.equal(d.market_cap, 5.2e12); assert.equal(d.homepage_url, 'https://www.apple.com'); assert.equal(d.list_date, '1980-12-12');
  assert.equal(d.total_employees, 164000); assert.equal(d.sic_description, 'Consumer Electronics'); assert.equal(d.type, 'CS'); assert.equal(d.currency_name, 'usd');
  assert.ok(!r.text.includes('NEVER-PASSED-ON') && !r.text.includes('logo.example') && !r.text.includes('img.example') && !r.text.includes('fmpfixture'));
  assert.deepEqual(r.doc.dividends.results[0], {ticker: 'AAPL', cash_amount: 0.27, currency: 'USD', dividend_type: 'CD', ex_dividend_date: '2026-11-10', record_date: '2026-11-10', pay_date: '2026-11-13',
    declaration_date: '2026-10-30', frequency: 4});
  assert.deepEqual(r.doc.splits.results[0], {ticker: 'AAPL', execution_date: '2020-08-31', split_from: 1, split_to: 4});
  assert.deepEqual(r.doc.news.results[0], {title: 'A headline', article_url: 'https://example.com/a', description: 'A summary.', tickers: ['AAPL'], published_utc: '2026-12-01T21:31:00Z', publisher: {name: 'Example Wire'}});
  assert.deepEqual(r.doc.related.results, [{ticker: 'MSFT'}, {ticker: 'BRK.B'}]);
  assert.equal(r.doc.snapshot.ticker.day.c, 351.19); assert.equal(r.doc.snapshot.ticker.prevDay.c, 354);
});

test('/poly: what FMP does not have stays Massive\'s refusal, and indicators are worked out from the daily bars', async () => {
  const s = await ask('/poly/short?ticker=AAPL', {massive: 403});
  assert.equal(s.doc.http, 403); assert.ok(!s.calls.some(c => c.startsWith('financialmodelingprep.com')));
  const t = await ask('/poly/tech?ticker=AAPL', {massive: 403});
  const closes = [...DAILY].reverse().map(x => x.close), n = closes.length;
  const sma = closes.slice(n - 50).reduce((a, b) => a + b, 0) / 50;
  assert.ok(Math.abs(t.doc.sma.results.values[0].value - sma) < 1e-9); assert.equal(t.doc.sma.results.values[0].timestamp, Date.UTC(2026, 11, 1, 5));
  assert.equal(t.doc.sma.results.values.length, 30);
  assert.equal(t.doc.rsi.results.values[0].value, 100, 'a series that only rises has an RSI of 100');
  assert.ok(t.doc.ema.results.values[0].value > sma && t.doc.macd.results.values[0].histogram !== undefined);
  const live = await ask('/poly/short?ticker=AAPL', {body: {results: [{settlement_date: '2026-11-14'}], status: 'OK'}});
  assert.equal(live.doc.results[0].settlement_date, '2026-11-14'); assert.ok(!live.calls.some(c => c.startsWith('financialmodelingprep.com')));
});

test('the worker change is eleven ledgered hunks and both preservation chains know it', () => {
  const hash = s => crypto.createHash('sha256').update(s).digest('hex'), t = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/worker-massive-standin/transition.json'), 'utf8'));
  let raw = require('./helpers/worker-userstore-preservation.cjs').peelDeepIntraday(fs.readFileSync(path.join(__dirname, '..', t.path), 'utf8'), t.path);   // 2026-12-16: the deep intraday layer is the newest
  /* 2026-12-15: a later ledgered change (the stale-bank tail) sits on top of this one; it is peeled first, hunk for hunk. */
  const later = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/worker-stale-tail/transition.json'), 'utf8'));
  if (hash(raw) === later.after_sha256) { for (const e of [...later.replacements].reverse()) { assert.equal(raw.split(e.after).length, 2); raw = raw.replace(e.after, () => e.before); } assert.equal(hash(raw), later.before_sha256); }
  assert.equal(hash(raw), t.after_sha256); assert.equal(t.replacements.length, 11);
  for (const e of [...t.replacements].reverse()) { assert.equal(raw.split(e.after).length, 2); raw = raw.replace(e.after, () => e.before); }
  assert.equal(hash(raw), t.before_sha256);
  assert.equal(require('./helpers/worker-userstore-preservation.cjs').normalize(fs.readFileSync(path.join(__dirname, '..', t.path), 'utf8'), t.path).length > 0, true);
  assert.match(fs.readFileSync(path.join(__dirname, 'helpers/worker-userstore-preservation.cjs'), 'utf8'), /function normalize\(raw,file\)\{(?:raw=peelStaleTail\(raw,file\);)?raw=peelMassiveStandin\(raw,file\);raw=peelCryptoTape\(raw,file\);/);
  assert.match(fs.readFileSync(path.join(__dirname, 'deployment/worker_userstore_preservation.py'), 'utf8'), /def normalize\(raw,file\):\n(?:    raw = peel_stale_tail\(raw, file\)\n)?    raw = peel_massive_standin\(raw, file\)\n    raw = peel_crypto_tape\(raw, file\)/);
});

test('the stand-in asks FMP, then Yahoo when FMP gives nothing, names no key in what it returns, and the Worker asks Massive first', () => {
  const src = fs.readFileSync(path.join(SRC, 'massive-standin.js'), 'utf8'), index = fs.readFileSync(path.join(SRC, 'index.js'), 'utf8');
  assert.deepEqual([...new Set((src.match(/https:\/\/[a-z0-9.\-]+/g) || []))].sort(), ['https://api.massive.com', 'https://feeds.finance.yahoo.com', 'https://financialmodelingprep.com', 'https://query1.finance.yahoo.com']);
  assert.ok(!/console\.(log|error|warn)/.test(src) && !src.includes('\x40'));
  assert.ok(!/cusip|isin|figi/i.test(src.replace(/\/\/[^\n]*/g, '')), 'no identifier field is read');
  assert.match(index, /const snapData = await snapshotTickers\(snapUrl, tickers, env, \{ cf: \{ cacheTtl: 30, cacheEverything: true \} \}\);/);
  assert.match(index, /const hostsToTry = abs \? \[""\] : \(massiveOff\(env\) \? \[\] : hosts\);/);
  /* the chart (jh-chart-engine.js volumeCodec) reads a bar's volume only when the source starts with a name it knows */
  const chart = fs.readFileSync(path.join(__dirname, '../jh-chart-engine.js'), 'utf8');
  assert.ok(chart.includes('if(s.indexOf("polygon")===0 || s.indexOf("forming-session")===0) return true;'));
  assert.ok(index.includes('"polygon stand-in: fmp (warehouse empty)"'));
  assert.match(src, /if \(!massiveOff\(env\)\) \{\n    const r = init \? await fetch\(snapUrl, init\) : await fetch\(snapUrl\);\n    if \(!refused\(r\.status\)\) return r\.json\(\);/);
});
