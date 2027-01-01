// Khalid's rule of 2026-12-10, "You should be able to do everything yourself": price alerts on gold, oil and every other future could not
// go off, because Yahoo sends no bars for a future over five days. The route now takes the last days of a month instead.
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path'), crypto = require('node:crypto');
const ROOT = path.join(__dirname, '..'), SRC = path.join(ROOT, 'cloudflare/workers/justhodl-data-proxy/src/short-range.js');
const load = async () => import('data:text/javascript;base64,' + Buffer.from(fs.readFileSync(SRC, 'utf8')).toString('base64'));
const known = { chart: { result: [{ meta: { symbol: 'GC=F' } }] } }, bars = (n) => Array.from({ length: n }, (_, i) => ({ time: i, close: 100 + i }));

test('an empty answer over a few days becomes the last days of a month', async () => {
  const { shortRange } = await load(); let asked = 0; const month = async () => { asked++; return bars(23); };
  const got = await shortRange(known, [], '5d', month); assert.equal(got.length, 5); assert.equal(got[4].close, 122); assert.equal(asked, 1);
  assert.equal((await shortRange(known, [], '1d', month)).length, 1);
});
test('an answer with bars, a longer range and an unknown symbol are left alone and cost no second question', async () => {
  const { shortRange } = await load(), never = async () => assert.fail('asked again'), four = bars(4);
  assert.equal(await shortRange(known, four, '5d', never), four); assert.deepEqual(await shortRange(known, [], '1mo', never), []); assert.deepEqual(await shortRange(known, [], 'max', never), []);
  for (const d of [null, {}, { chart: { result: null, error: { code: 'Not Found' } } }]) assert.deepEqual(await shortRange(d, [], '5d', never), []);
});
test('when the month fails too, the answer stays empty instead of an error', async () => {
  const { shortRange } = await load(); assert.deepEqual(await shortRange(known, [], '5d', async () => { throw new Error('down'); }), []);
});
test('the Worker change is ledgered in both preservation chains', () => {
  const hash = (s) => crypto.createHash('sha256').update(s).digest('hex'), H = require('./helpers/worker-userstore-preservation.cjs'), t = require('./fixtures/worker-short-range/transition.json'), raw = fs.readFileSync(path.join(ROOT, t.path), 'utf8');
  assert.equal(hash(H.peelYahooStandIn(raw, t.path)), t.after_sha256); assert.equal(hash(H.peelShortRange(raw, t.path)), t.before_sha256);
  assert.match(fs.readFileSync(path.join(__dirname, 'deployment/worker_userstore_preservation.py'), 'utf8'), /raw = peel_short_range\(raw, file\)/);
});
