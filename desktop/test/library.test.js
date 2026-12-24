'use strict';
const test = require('node:test');
const assert = require('node:assert');
const path = require('path');
const { SeriesLibrary, cleanRow, datasetHref, CATS } = require('../src/main/library');
const { cleanSeriesId, seriesUrl } = require('../src/main/links');

const LIB = path.join(__dirname, '..', '..', 'jh-search-lib.js');

// The static index files the search library engine writes, cut down to three documents.
const FILES = {
  'data/search-lib/v2/manifest.json': { base: 'data/search-lib/v2/a/', gen: 'x', chunk: 1000, key: 2, top: 'packed', docs: 2118836, split: [],
    categories: [{ id: 's', name: 'Stocks', n: 7369 }, { id: 'e', name: 'Economy', n: 1949529 }, { id: 'u', name: 'Futures', n: 51590 }] },
  'data/search-lib/v2/a/t/un.json': { unemployment: '0e0e', unemployed: '2d' },
  'data/search-lib/v2/a/t/ra.json': { rate: '0e0e', rates: '0e' },
  'data/search-lib/v2/a/d/0.json': { b: 0, r: [
    ['fred:UNRATE', 'US Unemployment Rate', 'e', 'FRED', 'M · 2026-07-01'],
    ['lib:dol/ar539.AK.iur', 'Alaska: Insured unemployment rate (weekly)', 'e', 'US DOL', 'W · 2026-12-05'],
    ['eurostat:UNE_RT_M', 'Unemployment by sex and age, monthly', 'd', 'Eurostat', ''],
  ] },
};
function fakeFetch(seen) {
  return async (url) => {
    seen.push(url);
    const key = Object.keys(FILES).find(k => url.split('?')[0].endsWith('/' + k));
    if (!key) return { status: 404, ok: false, json: async () => null };
    return { status: 200, ok: true, json: async () => JSON.parse(JSON.stringify(FILES[key])) };
  };
}

test('the app runs the site\'s own series search and reads the public bucket first', async () => {
  const seen = [];
  const lib = new SeriesLibrary({ files: ['/no/such/file.js', LIB], fetch: fakeFetch(seen) });
  const r = await lib.search('unemployment rate');
  assert.equal(lib.file, LIB);
  assert.ok(lib.version);
  assert.deepEqual(r.rows.map(x => x.id), ['fred:UNRATE', 'lib:dol/ar539.AK.iur']);
  assert.equal(r.rows[0].sym, 'UNRATE');
  assert.equal(r.rows[0].cat, 'e');
  assert.equal(r.total, 2);
  assert.deepEqual(r.counts, { e: 2 });
  assert.ok(seen[0].startsWith('https://justhodl-dashboard-live.s3.amazonaws.com/data/search-lib/v2/manifest.json'));
});

test('a category filter and the live category sizes', async () => {
  const lib = new SeriesLibrary({ files: [LIB], fetch: fakeFetch([]) });
  const d = await lib.search('unemployed', { cat: 'd' });
  assert.deepEqual(d.rows.map(x => x.id), ['eurostat:UNE_RT_M']);
  const none = await lib.search('unemployment', { cat: 'u' });
  assert.equal(none.rows.length, 0);
  assert.equal(none.counts.e, 2);
  const info = await lib.info();
  assert.equal(info.docs, 2118836);
  assert.equal(info.counts.e, 1949529);
  const bad = await lib.search('x', { cat: 'zz', limit: 99999 });
  assert.equal(bad.cat, '');
});

test('without the search code or the network the search says so instead of failing', async () => {
  const none = new SeriesLibrary({ files: ['/no/such/file.js'], fetch: fakeFetch([]) });
  const r = await none.search('gold');
  assert.equal(r.rows.length, 0);
  assert.match(r.error, /not in this build/);
  assert.equal(await none.info(), null);
  const down = new SeriesLibrary({ files: [LIB], fetch: async () => { throw new Error('offline'); } });
  const r2 = await down.search('gold');
  assert.equal(r2.rows.length, 0);
  assert.match(r2.error, /could not be read/);
});

test('rows carry plain fields only; datasets open in the data library', () => {
  assert.equal(CATS.length, 10);
  assert.deepEqual(cleanRow({ id: '^TNX', sym: '^TNX', name: 'US 10Y', cat: 'b', src: 'Yahoo', info: '', head: 1, n: 8, extra: () => 1 }),
    { id: '^TNX', sym: '^TNX', name: 'US 10Y', cat: 'b', src: 'Yahoo', info: '', head: true });
  assert.equal(cleanRow({ name: 'no id' }), null);
  assert.equal(cleanRow({ id: 'x', cat: 'zz' }).cat, 'e');
  assert.equal(datasetHref('eurostat:UNE_RT_M'), '/library.html?p=eurostat&ds=eurostat%3AUNE_RT_M');
  assert.equal(datasetHref('PLAIN'), '/library.html?p=instrument&ds=PLAIN');
});

test('series ids keep their case and open on the chart', () => {
  assert.equal(cleanSeriesId('fred:UNRATE'), 'fred:UNRATE');
  assert.equal(cleanSeriesId(' lib:dol/ar539.AK.iur '), 'lib:dol/ar539.AK.iur');
  assert.equal(cleanSeriesId('bis:WS_XRU:A.AT.EUR.A'), 'bis:WS_XRU:A.AT.EUR.A');
  assert.equal(cleanSeriesId('^TNX'), '^TNX');
  assert.equal(cleanSeriesId('GC=F'), 'GC=F');
  assert.equal(cleanSeriesId('a b'), '');
  assert.equal(cleanSeriesId('<script>'), '');
  assert.equal(cleanSeriesId('x"y'), '');
  assert.equal(cleanSeriesId(''), '');
  assert.equal(cleanSeriesId('x'.repeat(300)), '');
  assert.equal(seriesUrl('fred:UNRATE', '1D'), 'https://justhodl.ai/chart.html#s=fred%3AUNRATE&tf=1D');
  assert.equal(seriesUrl('lib:dol/ar539.AK.iur'), 'https://justhodl.ai/chart.html#s=lib%3Adol%2Far539.AK.iur');
});

test('a lookup whose file never finishes downloading still answers, with an error the search box retries on (2026-12-17)', async () => {
  const seen = [];
  const ok = fakeFetch(seen);
  // the term file stalls forever; everything else answers
  const fetch = (url) => (/\/t\/un\.json/.test(url) ? new Promise(() => {}) : ok(url));
  const lib = new SeriesLibrary({ files: [LIB], fetch, wait: 300 });
  const t0 = Date.now();
  const r = await lib.search('unemployment rate');
  assert.ok(Date.now() - t0 < 3000);
  assert.deepEqual(r.rows, []);
  assert.match(r.error, /could not be read/);
});
