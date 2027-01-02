// Change views stay readable when a coin's launch years dwarf the rest - Khalid, Jan 1 2027: "Why doesn't coppock work on btc and eth".
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const eng = fs.readFileSync(path.join(__dirname, '..', 'jh-chart-engine.js'), 'utf8');
const L = require('./fixtures/chart-clip-scale/pairs.json')['jh-chart-engine.js'];
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');

function kit(range) {
  const M = 'if(clipPts.length<12){ clipPts=null; clipNote(""); }\n  }', i = eng.indexOf('  var clipPts=null'), j = eng.indexOf(M, i) + M.length;
  const notes = [];
  const doc = { querySelectorAll: (q) => (q === '.jhfu-f .jhfu-v' ? [{ offsetParent: {}, nextSibling: null, parentNode: { insertBefore: (n) => { n.parentNode = 'row'; } } }] : []), getElementById: (id) => id === 'rngbar' ? { parentNode: { insertBefore: () => {} }, nextSibling: null } : id === 'jh-clipnote' ? (notes.el || null) : null,
    createElement: () => (notes.el = { style: {}, setAttribute() {}, remove() { notes.el = null; } }) };
  const chart = { timeScale: () => ({ getVisibleRange: () => range }) };
  const win = {}, f = new Function('chart', 'document', 'window', eng.slice(i, j) + '\n return { clipFit, clipRange };');
  return { api: f(chart, doc, win), notes, win };
}
function month(n) { return Date.UTC(2010, 6 + n, 1) / 1000; }

test('a launch-year spike is left off the scale and named; the rest fits', () => {
  const pts = [];
  for (let n = 0; n < 200; n++) pts.push({ time: month(n), value: n < 14 ? 206587 * Math.exp(-n / 3) : 80 * Math.sin(n / 9) });
  const { api, notes } = kit({ from: month(0), to: month(199) });
  let applied = null; const s = { applyOptions: (o) => { applied = o.autoscaleInfoProvider; } };
  api.clipFit(s, pts);
  const r = applied(() => ({ priceRange: { minValue: -80, maxValue: 206587 }, margins: { above: 5, below: 5 } }));
  assert.ok(r.priceRange.maxValue < 500, JSON.stringify(r));
  assert.ok(r.priceRange.minValue < -70);
  assert.match(notes.el.textContent, /Off the scale: 2010-2011 \(as far as \+206,587\)/);
});

test('an ordinary line keeps its usual fit and no note', () => {
  const pts = [];
  for (let n = 0; n < 200; n++) pts.push({ time: month(n), value: 20 * Math.sin(n / 7) + n * 0.1 });
  const { api, notes } = kit({ from: month(0), to: month(199) });
  let applied = null; const s = { applyOptions: (o) => { applied = o.autoscaleInfoProvider; } };
  api.clipFit(s, pts);
  const base = { priceRange: { minValue: -20, maxValue: 40 } };
  assert.strictEqual(applied(() => base), base);
  assert.ok(!notes.el);
});

test('a shorter range that leaves the launch years out fits as usual', () => {
  const pts = [];
  for (let n = 0; n < 200; n++) pts.push({ time: month(n), value: n < 14 ? 206587 * Math.exp(-n / 3) : 80 * Math.sin(n / 9) });
  const { api } = kit({ from: month(140), to: month(199) });
  let applied = null; const s = { applyOptions: (o) => { applied = o.autoscaleInfoProvider; } };
  api.clipFit(s, pts);
  const base = { priceRange: { minValue: -80, maxValue: 80 } };
  assert.strictEqual(applied(() => base), base);
});

test('the edit is the newest engine ledger layer, peeled first', () => {
  assert.strictEqual(sha(ledger.peelTurnX(eng, 'jh-chart-engine.js')), L.after);   // newer layers peel first
  assert.strictEqual(sha(ledger.peelClipScale(eng, 'jh-chart-engine.js')), L.before);
});

test('typing ETH puts Ethereum first, and a coin never matches the middle of another word', () => {
  const E = '    return out;\n  }', i = eng.indexOf('  var SEARCH_ALIASES=['), j = eng.indexOf(E, eng.indexOf('function aliasHits', i)) + E.length;
  const f = new Function('window', eng.slice(i, j) + '\n return aliasHits;');
  const hits = f({});
  assert.strictEqual(hits('ETH')[0].s, 'ETH-USD');
  assert.strictEqual(hits('ether')[0].s, 'ETH-USD');
  assert.strictEqual(hits('btc')[0].s, 'BTC-USD');
  assert.ok(!hits('solar').some((h) => h.s === 'SOL-USD'));
  assert.ok(!hits('ethanol').some((h) => h.s === 'ETH-USD'));
  assert.strictEqual(hits('us10y')[0].s, 'FRED:DGS10');
});
