'use strict';
// The data library page (library.html + jh-data-library.js) against justhodl-data-library's own files:
// tests/fixtures/data-library/files.json.gz holds index.json, four provider heads and one FRED page, built by the engine
// from its recorded slice of the symbol directory (2026-12-12). Khalid: every provider's data under its own provider,
// easy to find, view and open on the chart; S&P 500 first and the leaders on top.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const L = require(path.join(R, 'jh-data-library.js'));
const FILES = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'data-library', 'files.json.gz'))).toString('utf8'));
const PAGE = fs.readFileSync(path.join(R, 'library.html'), 'utf8');

function stub() { return { addEventListener() {}, querySelectorAll: () => [], value: '', hidden: false }; }
async function mountAt(search) {
  const els = {};
  const doc = { title: 'x', getElementById: (id) => (els[id] = els[id] || Object.assign(stub(), { innerHTML: '' })) };
  const win = { document: doc, location: { search, href: '' }, URLSearchParams };
  const asked = [];
  const fetchJSON = (url) => {
    asked.push(url);
    const key = url.replace(/^https:\/\/justhodl\.ai\//, '').replace(/^\//, '');
    return FILES[key] ? Promise.resolve(FILES[key]) : Promise.reject(new Error('status 404'));
  };
  L.mount(win, { fetchJSON });
  for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r));
  return { html: Object.values(els).map((e) => e.innerHTML).join('\n'), asked };
}

test('the page loads its module, mounts it, and keeps its own order and its own charts', () => {
  const a = PAGE.indexOf('/jh-data-library.js'), b = PAGE.indexOf('JHDataLibrary.mount(window)');
  assert.ok(a > 0 && b > a);
  assert.ok(PAGE.includes('id="dl-root"'));
  assert.ok(PAGE.includes('<meta name="jh-primary-engine" content="justhodl-data-library">'));
  assert.ok(PAGE.includes('data-jh-own-order') && PAGE.includes('data-jh-no-long-history'));
  assert.ok(PAGE.includes('@media (max-width:820px)'), 'phone layout');
});

test('the home view lists every provider in its group with what it holds', async () => {
  const { html } = await mountAt('');
  const ix = FILES['data/library/index.json'];
  assert.ok(ix.providers.length >= 110);
  for (const p of ix.providers) assert.ok(html.includes('library.html?p=' + p.slug + '"'), p.slug);
  for (const g of ix.groups) if (ix.providers.some((p) => p.group === g.id)) assert.ok(html.includes('data-group="' + g.id + '"'), g.id);
  assert.ok(/Federal Reserve|FRED/.test(html) && /European Central Bank|ECB/.test(html));
  assert.ok(!/undefined|NaN|\[object/.test(html));
});

test('FRED opens with the S&P 500 first, every category, and View plus Chart on each series', async () => {
  const { html } = await mountAt('?p=fred');
  const head = FILES['data/library/p/fred.json'];
  assert.equal(head.featured[0][0], 'fred:SP500');
  const first = html.match(/class="dl-id">([^<]+)</);
  assert.equal(first[1], 'fred:SP500');
  for (const c of head.categories) assert.ok(html.includes('c=' + c.id + '"'), c.id);
  assert.ok(html.includes('/chart.html?s=fred%3ASP500'));
  assert.ok(html.includes('data-view="0"'));
  assert.ok(html.includes('/provider.html?p=fred'), 'stored files link');
  assert.ok(!/undefined|NaN|\[object/.test(html));
});

test('a category page lists its series from the engine file, most used first', async () => {
  const head = FILES['data/library/p/fred.json'];
  const cat = Object.keys(FILES).find((k) => k.startsWith('data/library/p/fred/')).split('/')[4];
  const { html, asked } = await mountAt('?p=fred&c=' + cat);
  assert.ok(asked.some((u) => u.includes('data/library/p/fred/' + cat + '/0.json')));
  const rows = FILES['data/library/p/fred/' + cat + '/0.json'].rows;
  const c = head.categories.find((x) => x.id === cat);
  assert.equal(rows.length, c.n <= 1000 ? c.n : 1000);
  for (const r of rows.slice(0, 5)) assert.ok(html.includes(r[0]), r[0]);
});

test('stocks and funds start with the S&P 500 fund, then the leaders, and open by ticker', async () => {
  const { html } = await mountAt('?p=instrument');
  const head = FILES['data/library/p/instrument.json'];
  assert.equal(head.featured[0][0], 'SPY');
  assert.equal(html.match(/class="dl-id">([^<]+)</)[1], 'SPY');
  assert.ok(html.includes('/chart.html?symbol=SPY'));
});

test('a provider kept as files says so and points at its files and engines', async () => {
  const { html } = await mountAt('?p=gdelt');
  assert.ok(/stored files/.test(html));
  assert.ok(html.includes('/provider.html?p=gdelt'));
});

test('a provider kept as files lists its files from the provider catalogue, largest first', async () => {
  FILES['data/providers/gdelt.json'] = { slug: 'gdelt', n_keys: 3, n_pages: 0, keys: [
    { key: 'data/warm/gdelt/events/20261212.export.CSV.zip', bytes: 5242880, age_h: 9.4, engines: ['justhodl-gdelt-full'] },
    { key: 'data/gdelt-tone.json', bytes: 20480, age_h: 30, engines: [] },
    { key: 'data/brain.json', bytes: 6597000, age_h: 277, engines: [] },
    { key: 'backups/retire-x/notes.json', bytes: 10, age_h: 1, engines: [] }] };
  try {
    const { html, asked } = await mountAt('?p=gdelt');
    assert.ok(asked.some((u) => /data\/providers\/gdelt\.json$/.test(u)));
    assert.ok(html.includes('Its files, largest first'));
    assert.ok(html.includes('data/warm/gdelt/events/20261212.export.CSV.zip') && html.includes('5.0 MB') && html.includes('justhodl-gdelt-full'));
    assert.ok(html.includes('gdelt tone') && html.includes('20 KB'));
    assert.ok(!/brain|backups|notes\.json/.test(html), 'private files are never listed');
  } finally { delete FILES['data/providers/gdelt.json']; }
});

test('an unknown provider gets a plain message, not a broken page', async () => {
  const { html } = await mountAt('?p=nosuch');
  assert.ok(/No library page/.test(html));
});

test('year change: percent for levels, points for rates', () => {
  const obs = [];
  for (let y = 2000; y <= 2002; y++) for (let m = 1; m <= 12; m++) obs.push([y + '-' + String(m).padStart(2, '0') + '-01', 100 * Math.pow(1.1, y - 2000)]);
  const mon = L.monthly(obs);
  assert.equal(mon.length, 36);
  const pct = L.yearChange(mon, false);
  assert.equal(pct[0][1], null);
  assert.ok(Math.abs(pct[12][1] - 10) < 1e-9);
  const pts = L.yearChange(mon, true);
  assert.ok(Math.abs(pts[12][1] - 10) < 1e-9);
  assert.equal(L.isRateUnit('Percent', [1, 2]), true);
  assert.equal(L.isRateUnit('Index 2015=100', [90, 110]), false);
  assert.equal(L.chartHref(['AAPL', 'Apple', 'i']), '/chart.html?symbol=AAPL');
  assert.equal(L.chartHref(['ecb:EXR:D.USD.EUR.SP00.A', 'x', 's']), '/chart.html?s=ecb%3AEXR%3AD.USD.EUR.SP00.A');
});
