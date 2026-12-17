// 2026-12-16 Khalid: "4h time frame doesnt show full history it stops at 27 oct 26". ops 8094: a coin's 4h and 1h views began
// 2026-10-27 - Coinbase hands 300 candles a request and the proxy asks at most four. ops 8095: FMP's BTCUSD intraday bars,
// stamped on New York's clock, carry Coinbase's closes hour for hour. The hours before Coinbase's first candle now come from FMP,
// joined on only when FMP's closes over Coinbase's first two days are the same coin's (massive-standin.js olderCoinRows).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const {pathToFileURL} = require('node:url');
const SRC = path.join(__dirname, '../cloudflare/workers/justhodl-data-proxy/src');
const workerURL = pathToFileURL(path.join(SRC, 'index.js'));
const DAY = 86400, HOUR = 3600, NOW = Date.UTC(2026, 11, 16, 6, 30), TODAY = Date.UTC(2026, 11, 16) / 1000;
const day = d => TODAY + d * DAY;
const bankRows = (a, b) => { const r = []; for (let d = a; d <= b; d++) r.push([day(d), 200, 202, 198, 200, 1000]); return r; };
const nyStamp = sec => {
  const p = Object.fromEntries(new Intl.DateTimeFormat('en-US', {timeZone: 'America/New_York', year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit', hourCycle: 'h23'}).formatToParts(new Date(sec * 1000)).map(x => [x.type, x.value]));
  return `${p.year}-${p.month}-${p.day} ${p.hour}:${p.minute}:${p.second}`;
};
// FMP's hourly rows for a NY-clock date window, newest first, close = 200 * scale, from 2023-01-01 on.
const fmpHours = (from, to, scale) => {
  const out = [];
  for (let t = Date.parse(to + 'T00:00:00Z') / 1000 + DAY + 6 * HOUR; t >= Date.parse(from + 'T00:00:00Z') / 1000; t -= HOUR) {
    const s = nyStamp(t);
    if (s.slice(0, 10) < from || s.slice(0, 10) > to || t < Date.UTC(2023, 0, 1) / 1000 || t > NOW / 1000) continue;
    out.push({date: s, open: 200 * scale, high: 201 * scale, low: 199 * scale, close: 200 * scale, volume: 3});
  }
  return out;
};

async function ask(route, {fmpScale = 1, fmpKey = 'fmpfixture'} = {}) {
  const calls = [], original = global.fetch, savedCaches = global.caches, savedNow = Date.now;
  Date.now = () => NOW;
  global.caches = {default: {match: async () => null, put: async () => {}}};
  global.fetch = async (input) => {
    const u = new URL(typeof input === 'string' ? input : input.url);
    calls.push(u.hostname + u.pathname + u.search.replace(/([?&]apikey=)[^&]*/i, '$1K'));
    if (u.hostname === 'bank.example') {
      if (['minute', 'hour'].includes(u.searchParams.get('span'))) return Response.json({warehouse_empty: true, bars: []});
      return Response.json({warehouse_empty: false, warehouse_key: 'data/warm/katlin/crypto-bars/BTC.json.gz', bars: bankRows(-60, -1), source_span: 'day', source_mult: 1});
    }
    if (u.hostname === 'api.exchange.coinbase.com') {
      const g = Number(u.searchParams.get('granularity'));
      if (g === 86400) return Response.json(Array.from({length: 300}, (_, i) => [day(-i), 198, 202, 200, 200, 77]));
      const end = Date.parse(u.searchParams.get('end')) / 1000;
      return Response.json(Array.from({length: 300}, (_, i) => [end - g * (i + 1), 199, 201, 200, 200, 4]));
    }
    if (u.hostname === 'financialmodelingprep.com') {
      assert.equal(u.searchParams.get('symbol'), 'BTCUSD');
      return Response.json(u.pathname === '/stable/historical-chart/1hour' ? fmpHours(u.searchParams.get('from'), u.searchParams.get('to'), fmpScale) : []);
    }
    throw new Error('unexpected host ' + u.hostname);
  };
  try {
    const worker = (await import(workerURL)).default;
    const env = {SYMDIR_URL: 'https://bank.example', POLYGON_KEY: 'fixture'};
    if (fmpKey) env.FMP_KEY = fmpKey;
    const r = await worker.fetch(new Request('https://worker.example' + route), env, {waitUntil: p => p});
    return {doc: await r.json(), calls};
  } finally { global.fetch = original; global.caches = savedCaches; Date.now = savedNow; }
}

test('bitcoin 4h reaches years back: FMP\'s hours before Coinbase\'s first candle, rebuilt to 4h', async () => {
  const {doc, calls} = await ask('/ohlc?ticker=BTC-USD&span=hour&mult=4&days=1500');
  const fmp = calls.filter(c => c.startsWith('financialmodelingprep.com/stable/historical-chart/1hour'));
  assert.equal(fmp.length, 16, 'paged back within the cap');
  assert.match(doc.source, /^coinbase public market data \+ fmp historical-chart 1hour 2023-0\d-\d\d to 2026-10-2\d$/);
  const t = doc.bars.map(b => b.time);
  assert.ok(t.every((x, i) => !i || x > t[i - 1]), 'oldest first, no repeats');
  assert.ok(t.every(x => x % (4 * HOUR) === 0), 'every bar on a 4h boundary (UTC)');
  assert.ok(t[0] < Date.UTC(2023, 6, 1) / 1000, 'reaches 2023: ' + new Date(t[0] * 1000).toISOString());
  assert.ok(doc.bars.length > 6000, String(doc.bars.length));
});

test('FMP is joined on only when it is the same coin; with no key nothing is asked', async () => {
  let r = await ask('/ohlc?ticker=BTC-USD&span=hour&mult=1&days=730', {fmpScale: 0.004});
  assert.equal(r.doc.source, 'coinbase public market data'); assert.equal(r.doc.bars.length, 1200);
  r = await ask('/ohlc?ticker=BTC-USD&span=hour&mult=1&days=730', {fmpKey: ''});
  assert.equal(r.doc.source, 'coinbase public market data');
  assert.ok(!r.calls.some(c => c.startsWith('financialmodelingprep.com')));
  r = await ask('/ohlc?ticker=BTC-USD&span=hour&mult=1&days=40');
  assert.ok(!r.calls.some(c => c.startsWith('financialmodelingprep.com')), 'a window Coinbase covers asks FMP nothing');
});

test('the coin change is two ledgered hunks on top of the deep intraday layer', () => {
  const hash = s => crypto.createHash('sha256').update(s).digest('hex');
  const t = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/worker-coin-history/transition.json'), 'utf8'));
  const below = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/worker-deep-intraday/transition.json'), 'utf8'));
  const raw = require('./helpers/worker-userstore-preservation.cjs').peelCryptoDeep(fs.readFileSync(path.join(__dirname, '..', t.path), 'utf8'), t.path);   // 2026-12-17: the crypto deep layer sits on top
  assert.equal(hash(raw), t.after_sha256); assert.equal(t.replacements.length, 2);
  const peeled = require('./helpers/worker-userstore-preservation.cjs').peelCoinHistory(raw, t.path);
  assert.equal(hash(peeled), t.before_sha256); assert.equal(t.before_sha256, below.after_sha256);
});

// 2026-12-16 (ops 8105): a 12h view is built from Coinbase's six-hour candles; two days of overlap were 8 of them, short of the 12
// the same-coin check needs, so bitcoin's 12h stayed on Coinbase's last 75 days
test('bitcoin 12h reaches years back too: the overlap holds enough six-hour candles to check the coin', async () => {
  const {doc} = await ask('/ohlc?ticker=BTC-USD&span=hour&mult=12&days=2000');
  assert.match(doc.source, /^coinbase public market data \+ fmp historical-chart 1hour 2023-0\d-\d\d to 2026-\d\d-\d\d$/);
  const t = doc.bars.map(b => b.time);
  assert.ok(t.every((x, i) => !i || x > t[i - 1]), 'oldest first, no repeats');
  assert.ok(t.every(x => x % (12 * HOUR) === 0), 'every bar on a 12h boundary (UTC)');
  assert.ok(t[0] < Date.UTC(2023, 6, 1) / 1000, 'reaches 2023: ' + new Date(t[0] * 1000).toISOString());
});
