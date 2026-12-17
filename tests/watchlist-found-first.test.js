// Watchlist order (Khalid, 2026-12-17): rows with data on top (S&P 500 first), loading next, not found at the bottom.
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const vm = require('vm');
const SRC = fs.readFileSync(path.join(__dirname, '..', 'jh-tv-watchlist.js'), 'utf8');

function grab(name) {
  const i = SRC.indexOf('  function ' + name + '(');
  assert.ok(i >= 0, name + ' missing');
  let depth = 0, j = SRC.indexOf('{', i);
  for (; j < SRC.length; j++) { if (SRC[j] === '{') depth++; else if (SRC[j] === '}' && !--depth) break; }
  return SRC.slice(i, j + 1);
}
function sandbox(Q, inflight) {
  const spx = SRC.match(/var SPX_RE = (\/.*\/i);/);
  assert.ok(spx, 'SPX_RE missing');
  const ctx = { Q, inflight: inflight || {}, EXCH: /^(NASDAQ|NYSE|AMEX|SP|TVC|CAPITALCOM|FOREXCOM)$/ };
  vm.createContext(ctx);
  vm.runInContext('var SPX_RE = ' + spx[1] + ';' + grab('short') + grab('isSpxId') + grab('rowTier'), ctx);
  return ctx;
}

test('tiers: S&P 500 with data 0, data 1, loading 2, not found 3', () => {
  const Q = {
    'SP:SPX': { ok: true }, 'NASDAQ:AAPL': { ok: true }, 'TVC:XYZ': { ok: false, error: 'no bars' },
    'NYSE:IBM': { ok: false, pending: true }, 'ECONOMICS:USPMI': { ok: false, pending: true, error: 'no quote' },
    'SP:SPX_NODATA': { ok: false, error: 'x' },
  };
  const c = sandbox(Q);
  assert.strictEqual(c.rowTier('SP:SPX'), 0);
  assert.strictEqual(c.rowTier('NASDAQ:AAPL'), 1);
  assert.strictEqual(c.rowTier('NYSE:IBM'), 2);
  assert.strictEqual(c.rowTier('NEVER:ASKED'), 2);
  assert.strictEqual(c.rowTier('TVC:XYZ'), 3);
  assert.strictEqual(c.rowTier('ECONOMICS:USPMI'), 3, 'a retry after a failure stays at the bottom until data arrives');
});

test('S&P 500 names (index and SPY) are recognised, leveraged funds are not', () => {
  const c = sandbox({});
  ['SP:SPX', '^GSPC', 'SPX', 'AMEX:SPY', 'CAPITALCOM:US500', 'FOREXCOM:SPXUSD'].forEach((s) => assert.ok(c.isSpxId(s), s));
  ['NASDAQ:SPXL', 'SPXS', 'AMEX:SPYG'].forEach((s) => assert.ok(!c.isSpxId(s), s));
});

test('buildView puts tiers in order, stable inside a tier, and marks the first missing row', () => {
  assert.match(SRC, /rows\.sort\(function \(a, b\) \{ return a\.t - b\.t \|\| a\.o - b\.o; \}\);/);
  assert.match(SRC, /data-miss="No data found yet/);
  assert.match(SRC, /tierMoved\(ids\)/);
  assert.match(SRC, /if \(!Q\[id\]\.ok && SEEN\[id\]\) barQuote\(id, Q\[id\]\);/, 'chart-bar lookups only for rows the reader saw');
  assert.match(SRC, /slice\(0, 600\), true\)/, 'whole list asked once, capped at 600 rows');
});
