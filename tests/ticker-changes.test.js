// 2026-12-22 (ops 14838): NYSE:BK stopped at May 21, NASDAQ:PSKY at Oct 5. The listings only changed their letters (BNY, SKYD).
// The chart route carries a stopped bank on under the new ticker, only when both show the same prices; the watchlist row follows it.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const {pathToFileURL} = require('node:url');
const ROOT = path.join(__dirname, '..');
const url = pathToFileURL(path.join(ROOT, 'cloudflare/workers/justhodl-data-proxy/src/ticker-changes.js'));
const DAY = 86400, now = Date.UTC(2026, 11, 22, 15), today = Date.UTC(2026, 11, 22) / 1000;
const px = a => 100 + Math.sin(a) * 3;
const bank = (from, to) => { const b = []; for (let a = from; a >= to; a--) b.push({time: today - a * DAY, open: px(a), high: px(a) + 1, low: px(a) - 1, close: px(a), value: 5}); return {bars: b, source: 'warehouse', warehouse_key: 'k'}; };
const yahoo = (from, to, f = px) => { const t = [], q = {open: [], high: [], low: [], close: [], volume: []}; for (let a = from; a >= to; a--) { t.push(today - a * DAY); q.open.push(f(a)); q.high.push(f(a) + 1); q.low.push(f(a) - 1); q.close.push(f(a)); q.volume.push(9); } return {chart: {result: [{meta: {gmtoffset: 0}, timestamp: t, indicators: {quote: [q]}}]}}; };
const net = (doc, calls = []) => async u => { calls.push(String(u)); return String(u).endsWith('/data/ticker-changes.json') ? Response.json({renamed: {BK: {to: 'BNY', on: '2026-05-21', name: 'Bank of New York Mellon'}}}) : Response.json(doc); };

test('a stopped bank goes on under the new ticker', async () => {
  const {carryOn} = await import(url), calls = [];
  const out = await carryOn('https://b', 'BK', bank(400, 215), '1d', net(yahoo(260, 0), calls), now);
  assert.equal(out.bars.length, 186 + 215); assert.equal(out.bars.at(-1).time, today); assert.equal(out.tail_added, 215);
  assert.equal(out.ticker_now, 'BNY'); assert.match(calls[1], /chart\/BNY\?interval=1d/);
});
test('another company under the new letters is refused, and says so', async () => {
  const {carryOn} = await import(url), b = bank(400, 215);
  const out = await carryOn('https://b', 'BK', b, '1d', net(yahoo(260, 0, a => px(a) * 2)), now);
  assert.equal(out.bars.length, b.bars.length); assert.equal(out.tail_refused.source, 'yahoo BNY');
});
test('a current bank, an unlisted ticker and a failed read change nothing', async () => {
  const {carryOn} = await import(url), cur = bank(400, 1), old = bank(400, 215), calls = [];
  assert.equal(await carryOn('https://b', 'BK', cur, '1d', net(yahoo(260, 0), calls), now), cur); assert.equal(calls.length, 0);
  assert.equal(await carryOn('https://b', 'WBD', old, '1d', net(yahoo(260, 0)), now), old);
  assert.equal(await carryOn('https://b', 'BK', old, '1d', async () => { throw new Error('down'); }, now), old);
  assert.equal(await carryOn('https://b', '^GSPC', null, '1d', net({}), now), null);
});
test('a week view, or a ticker with no bank, is drawn from the new ticker', async () => {
  const {carryOn} = await import(url);
  const w = await carryOn('https://b', 'BK', null, '1wk', net(yahoo(260, 0)), now);
  assert.equal(w.bars.length, 261); assert.equal(w.ticker_now, 'BNY');
});
test('the route uses it', () => {
  const src = fs.readFileSync(path.join(ROOT, 'cloudflare/workers/justhodl-data-proxy/src/index.js'), 'utf8');
  assert.match(src, /import \{carryOn\} from '\.\/ticker-changes\.js'/); assert.equal((src.match(/await carryOn\(BUCKET_BASE, symbol/g) || []).length, 2);
});
test('a watchlist row follows the new ticker while its notes stay where he wrote them', () => {
  const w = fs.readFileSync(path.join(ROOT, 'jh-tv-watchlist.js'), 'utf8');
  const cut = (a, b) => w.slice(w.indexOf(a), w.indexOf(b, w.indexOf(a)));
  const f = new Function('root', 'isSec', 'Q', 'esc', cut('  function infoTarget(id) {', '  function openInfo(') + cut('  function noteKey(id) {', '\n') + '\n' + cut('  function usTicker(id) {', '  function changesBoot() {')
    + cut('  function liveTicker(id) {', '  function nyDate(') + cut('  function delayTag(id) {', '  // TradingView colours the digits')
    + "TCH = {BK: {to: 'BNY', on: '2026-05-21', name: 'Bank of New York Mellon'}}; return {infoTarget, noteKey, chartTarget, liveTicker, delayTag};");
  const x = f({}, () => false, {'NASDAQ:WBD': {ok: true, last_date: '2026-10-05', freq: 'D'}}, s => s);
  for (const id of ['NYSE:BK', 'BK']) { assert.equal(x.chartTarget(id), 'BNY'); assert.equal(x.liveTicker(id), 'BNY'); assert.equal(x.infoTarget(id), 'BNY'); assert.equal(x.noteKey(id), 'BK'); assert.match(x.delayTag(id), /now BNY/); }
  assert.equal(x.chartTarget('NASDAQ:AAPL'), 'AAPL'); assert.equal(x.noteKey('NASDAQ:AAPL'), 'AAPL'); assert.equal(x.chartTarget('TVC:DXY'), 'TVC:DXY');
  assert.match(x.delayTag('NASDAQ:WBD'), /ended/);
});
test('a changed row is quoted under the new ticker', () => {
  const w = fs.readFileSync(path.join(ROOT, 'jh-tv-watchlist.js'), 'utf8');
  assert.match(w, /function quoteRoute\(id\) \{ var ut = usTicker\(id\); if \(ut && TCH\[ut\]\) return/);
});
test('the worker change is three ledgered hunks and both preservation chains know it', () => {
  const hash = s => require('node:crypto').createHash('sha256').update(s).digest('hex');
  const t = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/worker-ticker-changes/transition.json'), 'utf8'));
  const raw = require('./helpers/worker-userstore-preservation.cjs').peelSignInDoor(fs.readFileSync(path.join(ROOT, t.path), 'utf8'), t.path);   // 2026-12-23: the sign-in door is the newest layer
  assert.equal(hash(raw), t.after_sha256); assert.equal(t.replacements.length, 3);
  assert.equal(hash(require('./helpers/worker-userstore-preservation.cjs').peelTickerChanges(raw, t.path)), t.before_sha256);
  assert.match(fs.readFileSync(path.join(__dirname, 'deployment/worker_userstore_preservation.py'), 'utf8'), /peel_ticker_changes\(raw, file\)/);
});
