// Standard trader names in every search box (2026-12-17, Khalid: "on every single system in the world us10y is for us 10
// year treasury. Fix and map everything so they can show on my watchlist and they are easily findable").
//
// jh-std-names.js (window.JHStdNames) reads jh-std-names-data.js, which scripts/build_std_names.py writes from the same
// table the symbol directory serves (aws/lambdas/justhodl-symdir/source/std-names.json). These tests check the page's
// lookup gives the same rows as the directory's std_names.find, and that the search dialog puts the typed name first.
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path'), vm = require('node:vm');
const { spawnSync } = require('node:child_process');
const R = path.join(__dirname, '..'), read = p => fs.readFileSync(path.join(R, p), 'utf8');

function load() {
  const ctx = { window: {}, Promise, fetch: () => Promise.reject(new Error('no network in tests')) };
  ctx.window.window = ctx.window;
  vm.createContext(ctx);
  vm.runInContext(read('jh-std-names-data.js'), ctx);
  vm.runInContext(read('jh-std-names.js').replace(/typeof window !== "undefined" \? window : this/, 'window'), ctx);
  return ctx.window.JHStdNames;
}
const QS = ['us10y', 'US 10 year treasury', 'dxy', 'ice boa semiworst', 'spx', 'es1!', 'gold', 'us1', 'eur', 'btc.d', 'hy oas',
  'bund', 'vix', 'cl1 comdty', '/es', 'xauusd', 'USGG10YR Index', '$spx', 'de02y', 'zz9', 'a',
  'MOVE Index', 'TY1 Comdty', 'CO1 Comdty', 'EC1 Curncy', 'UX1 Index', 'AAPL US Equity', '700 HK Equity', 'BRK/B US Equity', 'spxt',
  'gdpnow', 'injcsp', 'jolttotl', 'fedl01', 'usyc2y10', 'c 1 comdty', 'c1'];

test('the page lookup gives the directory rows, in the same order', () => {
  const J = load();
  const py = spawnSync('python3', ['-c', `
import json, sys
sys.path.insert(0, "aws/lambdas/justhodl-symdir/source")
import std_names
print(json.dumps({q: [r["id"] for r in std_names.find(q, 5)] for q in json.loads(sys.argv[1])}))
`, JSON.stringify(QS)], { cwd: R, encoding: 'utf8' });
  assert.equal(py.status, 0, py.stderr);
  const want = JSON.parse(py.stdout);
  for (const q of QS) assert.deepEqual(JSON.parse(JSON.stringify(J.find(q, 5).map(r => r.id))), want[q], q);
});

test('standard names resolve to real sources, S&P 500 first', () => {
  const J = load();
  assert.equal(J.lookup('us10y').name, 'US 10-year Treasury yield');
  assert.equal(J.lookup('us10y').ids[0], 'ustpar:10Y');
  assert.equal(J.lookup('ice boa semiworst').ids[0], 'fred:BAMLH0A0HYM2SYTW');
  assert.equal(J.lookup('dxy').ids[0], 'TVC:DXY');
  assert.equal(J.lookup('TVC:AU03Y') && J.lookup('TVC:AU03Y').id, 'AU03Y');
  assert.equal(J.find('us10y')[0].exact, true);
  const d = load() && JSON.parse(read('aws/lambdas/justhodl-symdir/source/std-names.json'));
  assert.equal(d.entries[0][0], 'S&P 500');
  for (const listed of ['ES', 'GOLD', 'BTC', 'DX', 'DJT', 'MOVE', 'AAA', 'IP']) assert.equal(J.lookup(listed), null, listed);
});

test('Bloomberg names: yellow keys, generic futures and equity tickers', () => {
  const J = load();
  assert.match(J.lookup('MOVE Index').name, /MOVE/);
  assert.equal(J.lookup('TY1 Comdty').ids[0], 'ZN=F');
  assert.equal(J.lookup('CL1 Comdty').ids[0], 'CL=F');
  assert.equal(J.lookup('ES1 Index').ids[0], 'ES=F');
  assert.equal(J.lookup('C 1 Comdty').ids[0], 'ZC=F');
  assert.equal(J.lookup('Z1'), null);                     // the Fed's Z.1, never FTSE futures
  assert.equal(J.lookup('AAPL US Equity').id, 'AAPL');
  assert.equal(J.lookup('7203 JT Equity').id, '7203.T');
  assert.equal(J.lookup('700 HK Equity').id, '0700.HK');
  assert.equal(J.lookup('VOD LN Equity').id, 'VOD.L');
  assert.equal(J.lookup('BRK/B US Equity').id, 'BRK-B');
  assert.equal(J.lookup('spxt').ids[0], '^SP500TR');
  assert.equal(J.lookup('gdpnow').ids[0], 'fred:GDPNOW');
  assert.equal(J.lookup('INJCJC Index').ids[0], 'fred:ICSA');
});

test('the search dialog loads the table and leads Best match with the typed standard name', () => {
  const s = read('jh-uni-search.js');
  assert.match(s, /s\.src = "\/jh-std-names\.js\?v=\d+[a-z]?"/);
  assert.match(s, /stdExact\.forEach\(function \(r\) \{ push\(r, "Best match"\); \}\);\s*\n\s*exact\.filter/);
  assert.match(s, /if \(!root\.JH_STD_NAMES\) loadStd\(\)/);
});
