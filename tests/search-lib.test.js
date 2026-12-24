// One search box for every series (2026-12-14, Khalid: "I like tradingview search bar ... search every single data in my
// system and pull it in a chart very easily. You should have name suggestions").
//
// justhodl-search-library builds static index files from data/library daily; jh-search-lib.js looks words up in them and
// jh-uni-search.js (the chart's search dialog) shows those rows first. These tests build the index from the Lambda's own
// small made-up library fixture (never published), run the page's lookup over it, and check the dialog's grouping.
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path'), vm = require('node:vm');
const { spawnSync } = require('node:child_process');
const R = path.join(__dirname, '..'), read = p => fs.readFileSync(path.join(R, p), 'utf8');

const PY = `
import json, sys
sys.path.insert(0, "aws/lambdas/justhodl-search-library/tests")
sys.path.insert(0, "aws/lambdas/justhodl-search-library/source")
import run_tests as T, search_core as C
index, rp, _, _ = T.lib_fixture()
docs, skipped = C.collect(index, rp, T.HEADS)
files, stats, split = C.build(docs)
print(json.dumps({"files": files, "split": split, "stats": stats, "heads": len([h for h in T.HEADS if any(d[1] == h["id"] for d in docs)])}))
`;

function built() {
  const r = spawnSync('python3', ['-c', PY], { cwd: R, encoding: 'utf8', maxBuffer: 64 << 20 });
  if (r.status !== 0) throw new Error('index build failed: ' + r.stderr);
  return JSON.parse(r.stdout);
}

function lib(B) {
  const man = { gen: 'test', base: 'data/search-lib/v2/a/', chunk: 1000, key: 2, top: 'packed', split: B.split, headline_docs: B.heads, docs: B.stats.docs, categories: {} };
  let calls = 0;
  const fetch = url => {
    calls++;
    if (url.includes(man.base) && !url.endsWith('.json?g=test')) throw new Error('a file is asked for without its build: ' + url);
    const p = url.replace(/^https:\/\/[^/]+\//, '').replace(/\?.*$/, '');
    let v = null;
    if (p === 'data/search-lib/v2/manifest.json') v = man;
    else if (p.startsWith(man.base)) v = B.files[p.slice(man.base.length)];
    return Promise.resolve(v === undefined || v === null ? { ok: false, status: 404, json: () => Promise.resolve(null) } : { ok: true, status: 200, json: () => Promise.resolve(JSON.parse(JSON.stringify(v))) });
  };
  const c = { console, setTimeout, clearTimeout, fetch, Promise, JSON, Math, Object, Array, String, Number, RegExp, Date, Map, Set, location: { hostname: 'justhodl.ai' } };
  c.window = c; vm.createContext(c); vm.runInContext(read('jh-search-lib.js'), c);
  return { L: c.JHSearchLib, calls: () => calls };
}

const B = built();
const first = async (L, q, cat) => { const r = await L.search(q, { cat: cat || '', limit: 10 }); return Array.from(r.rows, x => x.id); };

test('well-known names come first for the words people type', async () => {
  const { L } = lib(B);
  assert.equal((await first(L, 'us10y'))[0], '^TNX');
  assert.equal((await first(L, 'spx'))[0], '^GSPC');
  assert.equal((await first(L, 'unemployment rate'))[0], 'fred:UNRATE');
  assert.equal((await first(L, 'eur usd'))[0], 'fred:DEXUSEU');
  assert.equal((await first(L, 'gold'))[0], 'GC=F');
  assert.equal((await first(L, 'bitcoin'))[0], 'BTC-USD');
  assert.equal((await first(L, 'aapl'))[0], 'AAPL');
});

test('a category filter keeps only that kind', async () => {
  const { L } = lib(B);
  const r = await L.search('exchange', { cat: 'd', limit: 10 });
  assert.deepEqual(Array.from(r.rows, x => x.id), ['ecb:EXR']);
  assert.ok(Array.from(r.rows).every(x => x.cat === 'd'));
});

test('rows carry the name, category letter, source and dates, never values', async () => {
  const { L } = lib(B);
  const r = (await L.search('unemployment rate', { limit: 3 })).rows[0];
  assert.match(r.name, /Unemployment Rate/); assert.equal(r.cat, 'e');
  assert.match(r.info, /2026-11-01/);
  assert.equal(Object.keys(r).filter(k => /value|last_value|obs/.test(k)).length, 0);
});

test('a repeated word reads nothing new (no request bursts while typing)', async () => {
  const { L, calls } = lib(B);
  await L.search('unemployment', { limit: 5 }); const n = calls();
  await L.search('unemployment', { limit: 5 }); await L.search('unemployment', { limit: 5 });
  assert.equal(calls(), n);
});

function dialog() {
  const c = { console, setTimeout, clearTimeout, setInterval: () => 0, fetch: () => Promise.reject(new Error('offline')), Promise, JSON, Math, Object, Array, String, Number, RegExp, Date, Map, Set };
  c.window = c;
  c.document = { readyState: 'complete', addEventListener() {}, getElementById() { return null; }, createElement() { return { style: {}, setAttribute() {}, addEventListener() {}, querySelector() { return null; } }; }, head: { appendChild() {} }, body: { appendChild() {} } };
  c.localStorage = { getItem() { return null; }, setItem() {} }; c.addEventListener = () => {}; c.MutationObserver = function () { this.observe = () => {}; };
  vm.createContext(c); vm.runInContext(read('jh-uni-search.js'), c);
  return c.JHUniSearch;
}

test('the chart dialog shows library rows as Top results, with an Options tab', () => {
  const U = dialog(), s = read('jh-uni-search.js');
  assert.match(s, /\["options", "Options"\]/);
  assert.match(s, /\/jh-search-lib\.js\?v=/);
  const lib = [{ id: '^TNX', sym: '^TNX', name: 'US 10Y', kind: 'instrument', cls0: 'bonds', lib: true, src: 'Yahoo', chartable: true },
               { id: 'fred:DGS10', sym: 'fred:DGS10', name: '10-Year Treasury', kind: 'series', cls0: 'bonds', lib: true, src: 'FRED', chartable: true },
               { id: 'ecb:EXR', sym: 'ecb:EXR', name: 'Exchange Rates', kind: 'dataset', cls0: 'datasets', lib: true, src: 'ECB' }];
  U._setG({ q: 'us10y', local: [], server: [], alt: [], tv: [], catalog: [], wl: [], done: false, lib });
  const rows = Array.from(U.merged(), r => [r.id, r.grp, r.cls]);
  assert.deepEqual(rows.map(r => r[0]), ['^TNX', 'fred:DGS10', 'ecb:EXR']);
  assert.equal(rows[1][1], 'Top results');
  assert.equal(rows[0][2], 'bonds'); assert.equal(rows[2][2], 'datasets');
});

test('a well-known name leads Best match ahead of watchlist spreads that end in the word', async () => {
  const { L } = lib(B);
  const r = (await L.search('us10y', { limit: 5 })).rows[0];
  assert.equal(r.id, '^TNX'); assert.equal(r.head, true);
  const U = dialog();
  const libRows = [{ id: '^TNX', sym: '^TNX', name: 'United States 10 Year Government Bond Yield', kind: 'instrument', cls0: 'bonds', lib: true, head: true, src: 'Yahoo', chartable: true }];
  const wl = [{ id: 'TVC:CL10Y-TVC:US10Y', sym: 'US10Y', name: 'CL10Y-TVC:US10Y', kind: 'instrument', src: 'TVC', wl: ['Bonds'] }];
  U._setG({ q: 'us10y', local: [], server: [], alt: [], tv: [], catalog: [], wl, done: false, lib: libRows });
  const rows = Array.from(U.merged(), x => [x.id, x.grp]);
  assert.deepEqual(rows[0], ['^TNX', 'Best match']);
  assert.equal(rows[1][1], 'Best match');
});

// 2.0 (2026-12-24, governor issue #205): fewer files, always the same names. The last 1.x build stays where it was.
test('while the 2.x manifest is missing, the last 1.x build still answers', async () => {
  const letters = s => s.slice(0, 3), files = {}, enc = B.files;
  for (const [k, v] of Object.entries(enc)) {                       // the same index in the 1.x shape: three-letter shards, one top file per start
    if (k.startsWith('t/')) for (const [t, p] of Object.entries(v)) (files['t/' + letters(t) + '.json'] ||= {})[t] = p;
    else if (k.startsWith('top/')) for (const [p, x] of Object.entries(v)) files['top/' + p + '.json'] = x;
    else files[k] = v;
  }
  const old = { gen: 'old', base: 'data/search-lib/g/old/', chunk: 1000, split: [], headline_docs: B.heads, docs: B.stats.docs };
  const fetch = url => {
    const p = url.replace(/^https:\/\/[^/]+\//, '').replace(/\?.*$/, '');
    const v = p === 'data/search-lib/manifest.json' ? old : p.startsWith(old.base) ? files[p.slice(old.base.length)] : undefined;
    return Promise.resolve(v === undefined ? { ok: false, status: 404 } : { ok: true, status: 200, json: () => Promise.resolve(v) });
  };
  const c = { console, setTimeout, clearTimeout, fetch, Promise, JSON, Math, Object, Array, String, Number, RegExp, Date, Map, Set };
  c.window = c; vm.createContext(c); vm.runInContext(read('jh-search-lib.js'), c);
  const { L } = lib(B);
  for (const q of ['us10y', 'unemployment rate', 'eur usd', 'aap', 'go', 'b']) assert.deepEqual(await first(c.JHSearchLib, q), await first(L, q), q);
  assert.deepEqual(Array.from(await c.JHSearchLib.popular('c', 5), x => x.id), Array.from(await L.popular('c', 5), x => x.id));
});
