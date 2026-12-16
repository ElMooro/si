// 2026-12-15: a currency, future or index bank that stopped gets the newer days from Yahoo on the daily /yf-ohlc route,
// only when Yahoo matches the bank (src/stale-tail.js). ops 8041: EURUSD=X bank ended 2026-10-02, ^VIX 2026-09-04, GC=F 2026-12-11.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const {pathToFileURL} = require('node:url');
const SRC = path.join(__dirname, '../cloudflare/workers/justhodl-data-proxy/src');
const tailURL = pathToFileURL(path.join(SRC, 'stale-tail.js'));
const workerURL = pathToFileURL(path.join(SRC, 'index.js'));
const DAY = 86400;
const today = Math.floor(Date.now() / 1000 / DAY) * DAY;

function bankRows(fromAgo, toAgo, price) {   // [t,o,h,l,c,v] one a day, closes walk a little
  const out = [];
  for (let a = fromAgo; a >= toAgo; a--) { const c = price(a); out.push([today - a * DAY, c, c * 1.002, c * 0.998, c, null]); }
  return out;
}
function yahooDoc(fromAgo, toAgo, price, gmtoffset = 0) {
  const ts = [], q = {open: [], high: [], low: [], close: [], volume: []};
  for (let a = fromAgo; a >= toAgo; a--) { const c = price(a); ts.push(today - a * DAY - gmtoffset); q.open.push(c); q.high.push(c * 1.002); q.low.push(c * 0.998); q.close.push(c); q.volume.push(0); }
  return {chart: {result: [{meta: {gmtoffset}, timestamp: ts, indicators: {quote: [q]}}]}};
}
const eur = a => 1.08 + 0.0005 * Math.sin(a);

async function route(route, bank, yahoo) {
  const calls = [], original = global.fetch;
  global.caches = {default: {match: async () => null, put: async () => {}}};
  global.fetch = async input => {
    const u = new URL(typeof input === 'string' ? input : input.url);
    calls.push(u.hostname + u.pathname);
    if (u.hostname.endsWith('.amazonaws.com')) return Response.json({url: 'https://bank.example'});
    if (u.hostname === 'bank.example') return bank ? Response.json({warehouse_empty: false, warehouse_key: bank.key, last_modified: '2026-10-04T00:00:00Z', bars: bank.rows, source_span: 'day', source_mult: 1}) : Response.json({warehouse_empty: true, bars: []});
    if (u.hostname === 'query1.finance.yahoo.com') {
      assert.equal(u.searchParams.get('interval'), '1d');
      assert.equal(Number(u.searchParams.get('period2')) % 300, 0, 'period2 on a 5-minute step');
      return yahoo ? Response.json(yahoo(u)) : new Response('no', {status: 500});
    }
    throw new Error('unexpected host ' + u.hostname);
  };
  try {
    const worker = (await import(workerURL)).default;
    const res = await worker.fetch(new Request('https://worker.example' + route), {}, {waitUntil: () => {}});
    return {status: res.status, doc: await res.json(), calls};
  } finally { global.fetch = original; }
}

test('which symbols get a tail, and the rule for each', async () => {
  const m = await import(tailURL);
  for (const s of ['EURUSD=X', 'JPY=X', 'GC=F', 'CL=F', 'ES=F', '^VIX', '^GSPC', 'DX-Y.NYB']) assert.equal(m.tailEligible(s), true, s);
  for (const s of ['AAPL', 'BRK.B', 'BTC-USD', 'SPY', '', 'EURUSD', 'FX:EURUSD']) assert.equal(m.tailEligible(s), false, s);
  assert.equal(m.tailRule('EURUSD=X').max_median_distance, 0.005);
  assert.equal(m.tailRule('GC=F').max_median_distance, 0.01);
});

test('Yahoo bars land on their own day in the exchange clock', async () => {
  const m = await import(tailURL);
  const summer = m.yahooDayBars(yahooDoc(3, 1, eur, 3600));          // London midnight in summer = 23:00 UTC the day before
  assert.deepEqual(summer.map(b => b.time), [today - 3 * DAY, today - 2 * DAY, today - DAY]);
  assert.equal(summer[0].value, null, 'a zero FX volume is not a volume');
});

test('a stopped bank gets the newer days, banked bars untouched', async () => {
  const m = await import(tailURL);
  const pack = {bars: bankRows(80, 70, eur).map(r => ({time: r[0], open: r[1], high: r[2], low: r[3], close: r[4], value: null})), source: 'warehouse'};
  const out = m.joinTail(pack, m.yahooDayBars(yahooDoc(110, 0, a => eur(a) * 1.0004)), 'EURUSD=X', Date.now());
  assert.equal(out.source, 'warehouse+yahoo'); assert.equal(out.tail_added, 70);
  assert.equal(out.bars.at(-1).time, today); assert.deepEqual(out.bars.slice(0, 11), pack.bars);
  assert.equal(out.tail_match.shared_days, 11);
  const other = m.joinTail(pack, m.yahooDayBars(yahooDoc(110, 0, a => eur(a) * 1.02)), 'EURUSD=X', Date.now());   // 2% off: another instrument
  assert.equal(other.bars.length, 11); assert.equal(other.tail_refused.source, 'yahoo');
  const old = {bars: bankRows(400, 390, eur).map(r => ({time: r[0], open: r[1], high: r[2], low: r[3], close: r[4]})), source: 'warehouse'};
  assert.equal(m.joinTail(old, m.yahooDayBars(yahooDoc(450, 0, eur)), 'EURUSD=X', Date.now()), old, 'a bank older than 290 days is left as it is');
  const current = {bars: bankRows(10, 0, eur).map(r => ({time: r[0], open: r[1], high: r[2], low: r[3], close: r[4]}))};
  assert.equal(m.tailNeeded(current.bars, Date.now()), null);
});

test('EURUSD=X on /yf-ohlc: the stopped bank is carried to today from Yahoo', async () => {
  const r = await route('/yf-ohlc?symbol=EURUSD=X&range=max&interval=1d', {key: 'data/warm/tv-bars/universe/FX__EURUSD.json.gz', rows: bankRows(80, 74, eur)}, () => yahooDoc(130, 0, eur));
  assert.equal(r.status, 200); assert.equal(r.doc.source, 'warehouse+yahoo'); assert.equal(r.doc.tail_source, 'yahoo');
  assert.equal(r.doc.bars.at(-1).time, today); assert.equal(r.doc.count, 81); assert.equal(r.doc.warehouse_key, 'data/warm/tv-bars/universe/FX__EURUSD.json.gz');
});

test('a future whose Yahoo series does not match the bank is refused and named', async () => {
  const r = await route('/yf-ohlc?symbol=GC=F&range=max&interval=1d', {key: 'data/series-cache/2b/x.json', rows: bankRows(30, 4, a => 3700 + a)}, () => yahooDoc(80, 0, a => (3700 + a) * 1.05));
  assert.equal(r.doc.source, 'warehouse'); assert.equal(r.doc.count, 27); assert.equal(r.doc.tail_refused.source, 'yahoo');
});

test('Yahoo failing, a stock, a monthly read and a current bank all serve the bank as it was', async () => {
  let r = await route('/yf-ohlc?symbol=GC=F&range=max&interval=1d', {key: 'k', rows: bankRows(30, 4, a => 3700 + a)}, null);
  assert.equal(r.doc.source, 'warehouse'); assert.equal(r.doc.count, 27);
  r = await route('/yf-ohlc?symbol=AAPL&range=max&interval=1d', {key: 'data/warm/tv-bars/universe/US__AAPL.json.gz', rows: bankRows(30, 4, a => 200 + a)}, () => { throw new Error('Yahoo must not be asked'); });
  assert.equal(r.doc.source, 'warehouse'); assert.ok(!r.calls.some(c => c.startsWith('query1')));
  r = await route('/yf-ohlc?symbol=EURUSD=X&range=max&interval=1mo', {key: 'k', rows: bankRows(80, 74, eur)}, () => { throw new Error('no'); });
  assert.ok(!r.calls.some(c => c.startsWith('query1')));
  r = await route('/yf-ohlc?symbol=EURUSD=X&range=max&interval=1d', {key: 'k', rows: bankRows(20, 0, eur)}, () => { throw new Error('no'); });
  assert.ok(!r.calls.some(c => c.startsWith('query1')), 'a bank that holds today asks no one');
});

test('the worker change is two ledgered hunks and both preservation chains know it', () => {
  const hash = s => crypto.createHash('sha256').update(s).digest('hex'), t = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/worker-stale-tail/transition.json'), 'utf8'));
  /* the newest layer (2026-12-16, fixtures/worker-deep-intraday) sits on this one and is taken off first */
  let raw = require('./helpers/worker-userstore-preservation.cjs').peelDeepIntraday(fs.readFileSync(path.join(__dirname, '..', t.path), 'utf8'), t.path);
  assert.equal(hash(raw), t.after_sha256); assert.equal(t.replacements.length, 2);
  for (const e of [...t.replacements].reverse()) { assert.equal(raw.split(e.after).length, 2); raw = raw.replace(e.after, () => e.before); }
  assert.equal(hash(raw), t.before_sha256);
  assert.equal(require('./helpers/worker-userstore-preservation.cjs').normalize(fs.readFileSync(path.join(__dirname, '..', t.path), 'utf8'), t.path).length > 0, true);
  assert.match(fs.readFileSync(path.join(__dirname, 'deployment/worker_userstore_preservation.py'), 'utf8'), /def normalize\(raw,file\):\n    raw = peel_stale_tail\(raw, file\)\n    raw = peel_massive_standin\(raw, file\)/);
  const src = fs.readFileSync(path.join(SRC, 'stale-tail.js'), 'utf8');
  assert.deepEqual([...new Set(src.match(/https:\/\/[a-z0-9.\-]+/g))], ['https://query1.finance.yahoo.com'], 'Yahoo only');
  assert.ok(!/put_object|putObject|caches\.default\.put/.test(src), 'nothing is written');
});
