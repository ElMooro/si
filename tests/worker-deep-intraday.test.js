// 2026-12-16 Khalid: "4h time frame doesnt show full history it stops at 27 oct 26". ops 8093: Massive's newest-first answer is cut
// at 50,000 base bars (minutes), so every stock interval finer than a day began about 50 sessions back, and Massive's free plan
// answered 429 now and then, which was cached as an empty chart. The window before Massive's oldest bar now comes from FMP's
// intraday history, and a busy Massive is answered like a refusal (cloudflare/workers/justhodl-data-proxy/src/massive-standin.js).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const {pathToFileURL} = require('node:url');
const SRC = path.join(__dirname, '../cloudflare/workers/justhodl-data-proxy/src');
const workerURL = pathToFileURL(path.join(SRC, 'index.js'));
const HELD_AT = Date.UTC(2026, 11, 16, 15, 0), RealDate = Date;
class HeldDate extends RealDate { constructor(...a) { if (a.length) super(...a); else super(HELD_AT); } static now() { return HELD_AT; } }
const HOUR = 3600000;
// Massive's cut answer: four hourly bars from 2026-09-28 20:00 UTC, newest first, with a next_url.
const M0 = Date.UTC(2026, 8, 28, 20);
const CUT = {status: 'OK', next_url: 'https://api.polygon.io/v2/aggs/more', results: [4, 3, 2, 1, 0].map(i => ({t: M0 + i * HOUR, o: 100 + i, h: 101 + i, l: 99 + i, c: 100.5 + i, v: 10 + i}))};
// FMP's hourly rows (New York clock, newest first in each answer), one bar a day at 10:30, back to 2024-12-02.
function fmpHourly(from, to) {
  const out = [];
  for (let d = Date.parse(to + 'T00:00:00Z'); d >= Date.parse(from + 'T00:00:00Z'); d -= 86400000) {
    const day = new Date(d), wd = day.getUTCDay();
    if (wd === 0 || wd === 6 || d < Date.UTC(2024, 11, 2)) continue;
    out.push({date: day.toISOString().slice(0, 10) + ' 10:30:00', open: 50, high: 51, low: 49, close: 50.5, volume: 7});
  }
  return out;
}

async function ask(route, {massive = 200, body = CUT} = {}) {
  const asked = [], pending = [], original = global.fetch;
  global.Date = HeldDate;
  global.caches = {default: {match: async () => null, put: async () => {}}};
  global.fetch = async input => {
    const u = new URL(typeof input === 'string' ? input : input.url);
    asked.push(u.hostname + u.pathname + u.search.replace(/([?&]api_?key=)[^&]*/i, '$1K'));
    if (u.hostname.endsWith('.amazonaws.com')) return Response.json({url: 'https://bank.example'});
    if (u.hostname === 'bank.example') return Response.json({warehouse_empty: true, bars: []});
    if (u.hostname === 'api.polygon.io') return massive === 200 ? Response.json(body) : Response.json({status: 'ERROR', error: 'busy'}, {status: massive});
    if (u.hostname === 'financialmodelingprep.com') {
      const q = u.searchParams;
      if (u.pathname === '/stable/historical-chart/1hour') return Response.json(fmpHourly(q.get('from'), q.get('to')));
      if (u.pathname === '/stable/historical-chart/4hour') return Response.json(fmpHourly(q.get('from'), q.get('to')).map(x => ({...x, date: x.date.replace('10:30', '09:30')})));
      return Response.json([]);
    }
    throw new Error('not expected: ' + u.hostname);
  };
  try {
    const worker = (await import(workerURL)).default;
    const res = await worker.fetch(new Request('https://worker.example' + route), {POLYGON_KEY: 'fixture', FMP_KEY: 'fmpfixture'}, {waitUntil: p => pending.push(p)});
    const doc = JSON.parse(await res.text());
    await Promise.all(pending);
    return {doc, asked};
  } finally { global.Date = RealDate; global.fetch = original; }
}

test('a cut Massive answer gets FMP\'s older bars in front, back to the start of the asked window', async () => {
  const {doc, asked} = await ask('/ohlc?ticker=SPY&span=hour&mult=1&days=730');
  const fmp = asked.filter(x => x.startsWith('financialmodelingprep.com/stable/historical-chart/1hour'));
  assert.ok(fmp.length >= 10 && fmp.length <= 16, 'paged back over the window: ' + fmp.length);
  assert.ok(doc.older && doc.older.bars > 400, 'older bars: ' + JSON.stringify(doc.older));
  assert.equal(doc.older.source, 'fmp historical-chart 1hour');
  assert.ok(doc.source.startsWith('polygon (warehouse empty) + fmp historical-chart 1hour '), doc.source);
  const t = doc.bars.map(b => b.time);
  assert.ok(t.every((x, i) => !i || x > t[i - 1]), 'oldest first, no repeats');
  assert.ok(t[0] < Date.UTC(2025, 0, 1) / 1000, 'reaches back past 2025: ' + new Date(t[0] * 1000).toISOString());
  const massiveFirst = (M0 + HOUR) / 1000;   // the cut answer's oldest bar is dropped as a possible part of one
  assert.ok(doc.bars.filter(b => b.time >= massiveFirst).every(b => b.open >= 100), 'Massive\'s own bars are kept where it has them');
  assert.equal(doc.bars[doc.bars.length - 1].close, 104.5);
});

test('a pair Massive does not carry (EURUSD) is answered from FMP over the whole asked window', async () => {
  const {doc, asked} = await ask('/ohlc?ticker=EURUSD&span=hour&mult=1&days=730', {body: {status: 'OK', resultsCount: 0, results: []}});
  const fmp = asked.filter(x => x.startsWith('financialmodelingprep.com/stable/historical-chart/1hour?symbol=EURUSD'));
  assert.ok(fmp.length >= 10 && fmp.length <= 16, 'paged over the window: ' + fmp.length);
  assert.equal(doc.source, 'polygon stand-in: fmp (warehouse empty)');
  assert.ok(doc.bars.length > 400 && doc.bars[0].time < Date.UTC(2025, 0, 1) / 1000, doc.bars.length + ' bars');
  const r = await ask('/ohlc?ticker=EURUSD&span=day&mult=1&days=400', {body: {status: 'OK', resultsCount: 0, results: []}});
  assert.ok(!r.asked.some(x => x.startsWith('financialmodelingprep.com/stable/historical-chart')), 'a daily view is left to the chart\'s daily routes');
});

test('an empty answer without a results list (how Massive sends no bars) is answered from FMP too', async () => {
  for (const [path, iv] of [['/ohlc?ticker=EURUSD&span=hour&mult=1&days=730', '1hour'], ['/ohlc?ticker=EURUSD&span=hour&mult=4&days=1500', '4hour']]) {
    const {doc, asked} = await ask(path, {body: {status: 'OK', resultsCount: 0, queryCount: 0}});
    assert.ok(asked.some(x => x.startsWith('financialmodelingprep.com/stable/historical-chart/' + iv + '?symbol=EURUSD')), path);
    assert.equal(doc.source, 'polygon stand-in: fmp (warehouse empty)', path);
    assert.ok(doc.bars.length > 100, path + ' ' + doc.bars.length);
  }
});

test('a busy Massive is answered from FMP over the whole asked window, not five pages', async () => {
  const {asked} = await ask('/ohlc?ticker=NVDA&span=hour&mult=4&days=1500', {massive: 429});
  const fmp = asked.filter(x => x.startsWith('financialmodelingprep.com/stable/historical-chart/4hour?symbol=NVDA'));
  assert.ok(fmp.length > 5 && fmp.length <= 16, 'pages ' + fmp.length);   // the fixture's FMP has no bars before 2024-12-02, so paging stops there
});

test('FMP\'s windows are asked side by side, and a window wholly in the past is kept a day', async () => {
  const {standInBars} = await import(pathToFileURL(path.join(SRC, 'massive-standin.js')));
  const original = global.fetch, ttls = [];
  let open = 0, most = 0;
  global.Date = HeldDate;
  global.fetch = async (input, init) => {
    open++; most = Math.max(most, open); ttls.push(init && init.cf && init.cf.cacheTtl);
    await new Promise(done => setTimeout(done, 5)); open--;
    const q = new URL(typeof input === 'string' ? input : input.url).searchParams;
    return Response.json(fmpHourly(q.get('from'), q.get('to')));
  };
  try {
    const got = await standInBars({ticker: 'SPY', span: 'hour', mult: 4, from: '2022-11-07', to: '2026-12-16'}, {FMP_KEY: 'k'}, 120, 13);
    assert.ok(got.results.length > 100);
    assert.ok(most > 4, 'at most ' + most + ' at once');
    assert.equal(ttls[0], 120); assert.ok(ttls.slice(1).every(t => t === 86400), JSON.stringify(ttls));
  } finally { global.Date = RealDate; global.fetch = original; }
});

test('4h asks FMP\'s own 4hour bars for the older part; an answer that was not cut asks FMP nothing', async () => {
  let r = await ask('/ohlc?ticker=SPY&span=hour&mult=4&days=1500');
  assert.ok(r.asked.some(x => x.startsWith('financialmodelingprep.com/stable/historical-chart/4hour')));
  assert.ok(r.doc.older && r.doc.older.from === '2024-12-02', JSON.stringify(r.doc.older));
  r = await ask('/ohlc?ticker=SPY&span=hour&mult=4&days=1500', {body: {status: 'OK', results: CUT.results}});
  assert.ok(!r.asked.some(x => x.startsWith('financialmodelingprep.com')), 'nothing cut, nothing added');
  assert.equal(r.doc.source, 'polygon (warehouse empty)'); assert.equal(r.doc.older, undefined);
});

test('a busy (429) or failing Massive is answered from FMP, not cached as an empty chart', async () => {
  for (const status of [429, 503]) {
    const {doc} = await ask('/ohlc?ticker=SPY&span=hour&mult=1&days=60', {massive: status});
    assert.equal(doc.source, 'polygon stand-in: fmp (warehouse empty)', String(status));
    assert.ok(doc.count > 20, String(status) + ' ' + doc.count);
  }
});

test('the /ohlc change is one ledgered hunk on top of the stale-bank tail', () => {
  const hash = s => crypto.createHash('sha256').update(s).digest('hex');
  const t = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/worker-deep-intraday/transition.json'), 'utf8'));
  const top = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/worker-stale-tail/transition.json'), 'utf8'));
  const H = require('./helpers/worker-userstore-preservation.cjs');
  const raw = H.peelCoinHistory(fs.readFileSync(path.join(__dirname, '..', t.path), 'utf8'), t.path);
  assert.equal(hash(raw), t.after_sha256); assert.equal(t.replacements.length, 1);
  const peeled = require('./helpers/worker-userstore-preservation.cjs').peelDeepIntraday(raw, t.path);
  assert.equal(hash(peeled), t.before_sha256); assert.equal(t.before_sha256, top.after_sha256);
});
