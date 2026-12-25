// 2026-12-25: while the symbol engine is switched off (429) the chart, the watchlist and the economic series come from the files it saved; a real failure stays one.
const test = require('node:test'), assert = require('node:assert/strict'), path = require('node:path'), fs = require('node:fs'), crypto = require('node:crypto');
const { pathToFileURL } = require('node:url'), { gzipSync } = require('node:zlib');
const SRC = path.join(__dirname, '../cloudflare/workers/justhodl-data-proxy/src'), url = f => pathToFileURL(path.join(SRC, f));
const key = id => { const h = crypto.createHash('sha1').update(id).digest('hex'); return `/data/series-cache/${h.slice(0, 2)}/${h}.json`; };

async function ask(route, files, status = 429) {
  const kept = global.fetch, seen = [];
  global.caches = { default: { match: async () => null, put: async () => {} } };
  global.fetch = async (input, init) => {
    const u = new URL(typeof input === 'string' ? input : input.url);
    seen.push([u.host + u.pathname, init]);
    if (u.pathname === '/data/symdir/endpoint.json') return Response.json({ url: 'https://engine.example' });
    if (u.host === 'engine.example') return Response.json({ error: 'held' }, { status });
    if (u.host.endsWith('.amazonaws.com')) {
      const f = files[u.pathname];
      if (!f) return new Response('denied', { status: 403 });
      const raw = JSON.stringify(f);
      return new Response(u.pathname.endsWith('.gz') ? gzipSync(raw) : raw, { headers: { 'Last-Modified': 'Thu, 24 Dec 2026 23:00:00 GMT' } });
    }
    throw new Error('nobody else may be asked: ' + u.host);
  };
  try {
    const w = (await import(url('index.js'))).default;
    const r = await w.fetch(new Request('https://worker.example' + route), {}, { waitUntil: () => {} });
    return { status: r.status, doc: await r.json(), seen };
  } finally { global.fetch = kept; }
}
const day = (n, v) => [new Date(Date.UTC(2025, 11, 1) + n * 86400000).toISOString().slice(0, 10), v];
const obs = Array.from({ length: 389 }, (_, i) => day(i, 100 + i));

test('price history comes from the bank file, first hit in the engine\'s own order, once in six hours per place', async () => {
  const bars = [[1798036200, 1, 2, .5, 1.5, 10], [1798122600, 1.5, 3, 1, 2.5, 20]];
  for (const route of ['/ohlc?ticker=SPY&span=day&mult=1&days=12000', '/yf-ohlc?symbol=SPY&range=max&interval=1d']) {
    const r = await ask(route, { '/data/warm/tv-bars/universe/US__SPY.json.gz': { bars } });
    assert.equal(r.status, 200); assert.equal(r.doc.count, 2); assert.equal(r.doc.bars[1].close, 2.5);
    const f = r.seen.find(x => x[0].includes('US__SPY')); assert.equal(f[1].cf.cacheTtl, 21600);
  }
});
test('a coin, a currency and an index find their files; a symbol with no file still fails', async () => {
  const { bankKeys } = await import(url('saved-copies.js'));
  assert.equal((await bankKeys('BTC-USD'))[0], 'data/warm/katlin/crypto-bars/BTC.json.gz');
  assert.ok((await bankKeys('EURUSD=X')).includes('data/warm/tv-bars/universe/FX__EURUSD.json.gz'));
  assert.ok((await bankKeys('^VIX')).includes('data/warm/tv-bars/universe/TVC__VIX.json.gz'));
  assert.deepEqual(await bankKeys('../../x'), []);
  assert.equal((await ask('/ohlc?ticker=NOPE&span=day', {})).status, 502);
});
test('daily files never pretend to be hourly bars', async () => {
  const r = await ask('/yf-ohlc?symbol=SPY&range=max&interval=1mo', { '/data/warm/tv-bars/universe/US__SPY.json.gz': { bars: [[1798036200, 1, 2, .5, 1.5, 10]], freq: 'W' } });
  assert.equal(r.status, 502);
});
test('the engine\'s own failure is not hidden behind a saved copy', async () => {
  const files = { '/data/warm/tv-bars/universe/US__SPY.json.gz': { bars: [[1798036200, 1, 2, .5, 1.5, 10]] }, [key('fred:UNRATE')]: { id: 'fred:UNRATE', obs } };
  assert.equal((await ask('/ohlc?ticker=SPY&span=day', files, 500)).status, 502);
  assert.equal((await ask('/series?id=fred:UNRATE', files, 500)).status, 500);
});
test('an economic series is the saved answer, said to be one', async () => {
  const r = await ask('/series?id=FRED:UNRATE', { [key('fred:UNRATE')]: { id: 'fred:UNRATE', name: 'Unemployment rate', obs } });
  assert.equal(r.status, 200); assert.equal(r.doc.saved_copy, true); assert.equal(r.doc.obs.length, obs.length); assert.match(r.doc.saved_at, /2026/);
  assert.equal((await ask('/series?id=fred:NONE', {})).status, 429);
});
test('watchlist rows carry the figures the engine\'s quote() gives', async () => {
  const r = await ask('/quote?ids=AMEX:EWN,NYSE:ZZZ', { [key('AMEX:EWN')]: { name: 'EWN', freq: 'D', obs } });
  const q = r.doc.quotes['AMEX:EWN'];
  assert.equal(r.status, 200); assert.equal(q.last, 488); assert.equal(q.prev, 487); assert.equal(q.chg, 1); assert.equal(q.chg_pct, 0.205);
  assert.equal(q.mom_pct, 6.55); assert.equal(q.yoy_pct, 296.748); assert.equal(q.spark.length, 40); assert.deepEqual(r.doc.quotes['NYSE:ZZZ'], { ok: false });
});
test('the Worker change is ledgered in both chains', () => {
  const t = require('./fixtures/worker-saved-copies/transition.json'), H = require('./helpers/worker-userstore-preservation.cjs'), hash = s => crypto.createHash('sha256').update(s).digest('hex');
  const raw = fs.readFileSync(path.join(SRC, 'index.js'), 'utf8');
  assert.equal(hash(H.peelSecondSecret(raw, t.path)), t.after_sha256); assert.equal(hash(H.peelSavedCopies(raw, t.path)), t.before_sha256);
  assert.match(fs.readFileSync(path.join(__dirname, 'deployment/worker_userstore_preservation.py'), 'utf8'), /raw = peel_saved_copies\(raw, file\)/);
});
