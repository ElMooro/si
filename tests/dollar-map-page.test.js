'use strict';
// The Dollar desk's world map (dollar-indexes.html, tab "World map"; jh-dollar-map.js), on a real run of the engine cut by its dry run (ops 7040).
// Khalid, 2026-11-29: "i like your global map visual add the same to track how is every country worldwide doing against the dollar and gold
// which one is pumping, which are dumping, which are holding steady, same for gold. this is should be under my dollar dxy icon and engine".
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const J = require('../jh-dollar-map.js');
const FX = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'dollar-desk.json.gz'))).toString());
const DESK = FX.desk, BY = Object.fromEntries(DESK.currencies.map((r) => [r.ccy, r])), CBY = Object.fromEntries(DESK.countries.map((c) => [c.iso3, c]));
const WORLD = JSON.parse(read('assets/cds-world.json'));
const PAGE = read('dollar-indexes.html'), SCRIPT = read('jh-dollar-map.js'), GEN = read('scripts/build_workspaces.py');
const S = (over) => Object.assign({ layer: 'usd', win: '1M', smode: 'move', palette: 'rg', unit: 'country' }, over);
const num = (v) => typeof v === 'number' && Number.isFinite(v);

test('the map is added to the Dollar desk and nothing of the desk is renamed, moved or removed', () => {
  assert.match(PAGE, /<title>Dollar indexes · JustHodl AI<\/title>/);
  assert.match(PAGE, /💵 Dollar indexes/);
  assert.equal(PAGE.split('<script src="/jh-dollar-map.js?v=').length, 2, 'the script is loaded once');
  assert.match(PAGE, /JH_WS\.boot\('dollar'\);\n {4}try \{ if \(window\.JHDollarMap\) JHDollarMap\.mount\(window\); \} catch \(e\) \{\}/, 'mounted after the desk boots, and a failure of the map cannot stop the desk');
  for (const id of ['macro-modal', 'macro-body', 'macro-search-input', 'macro-add-series', 'macro-add-category', 'macro-reset', 'macro-focus']) assert.equal(PAGE.split('id="' + id + '"').length, 2, id);
  // the other desks built from the same markup are not given the map
  for (const other of ['securities-held-outright.html', 'ice-bofa-indices.html', 'macro-economic-data.html', 'inflows-outflows.html', 'universe-heatmap.html']) assert.ok(!read(other).includes('jh-dollar-map'), other);
  assert.match(GEN, /EXTRA = \{"dollar": \(/, 'the generator adds it for the dollar page only');
  // the desk he built stays the view the page opens on; the map is the other tab and the choice is kept
  assert.match(SCRIPT, /pick\(storedView, \["map", "indexes"\], S\.sel \? "map" : "indexes"\)/);
  assert.match(SCRIPT, /if \(macroBody\) macroBody\.style\.display = view === "map" \? "none" : "";/, "his view is hidden only while the map is shown, never changed");
  assert.ok(!/macro-body["']\)\.innerHTML|macroBody\.innerHTML|macroBody\.remove|macroBody\.className/.test(SCRIPT), "the map never writes into his view");
  assert.match(SCRIPT, /jh-reskin-skip/, "the site's recolouring leaves the data colours alone");
  assert.match(SCRIPT, /data-dwview='indexes'[^>]*>\S+ Dollar indexes</);
  assert.match(SCRIPT, /data-dwview='map'[^>]*>\S+ World map</);
});

test('one document: every country points at a currency, every currency is measured twice', () => {
  assert.equal(DESK.schema, 'dollar-desk.v1');
  assert.deepEqual(DESK.windows, J.WINDOWS);
  assert.equal(DESK.countries.length, 184);
  assert.equal(DESK.counts.countries_with_a_quote + DESK.counts.countries_blank, 184);
  assert.ok(DESK.counts.currencies >= 115 && DESK.counts.countries_with_a_quote >= 160, JSON.stringify(DESK.counts));
  for (const c of DESK.countries) {
    const row = J.rowOf(c, BY);
    assert.equal(!!row, !c.why_blank, c.iso3);
    if (row) assert.ok(row.countries.includes(c.iso3), c.iso3 + ' is listed under ' + row.ccy);
  }
  for (const r of DESK.currencies) {
    assert.ok(r.gold && num(r.gold.px), r.ccy + ' against gold');
    if (!r.is_dollar) { assert.ok(r.usd && num(r.per_usd) && Math.abs(r.per_usd * r.usd_per - 1) < 1e-4, r.ccy); assert.ok(J.STATES.includes(r.usd.state), r.ccy + ' ' + r.usd.state); }
  }
  // the euro's row draws twenty-three countries; the dollar's own row is the index, and the countries that use the dollar share it
  assert.equal(BY.EUR.countries.length, 23);
  assert.ok(BY.USD.is_dollar && BY.USD.pair === 'DXY' && num(BY.USD.usd.index) && BY.USD.countries.includes('ECU') && CBY.ECU.how === 'uses');
  assert.ok(CBY.VEN.why_blank && J.rowOf(CBY.VEN, BY) === null);
  assert.equal(JSON.stringify(DESK).includes('@'), false);
});

test('what a country is coloured by, on each layer and both ways of colouring', () => {
  const jp = CBY.JPN, row = BY.JPY;
  let v = J.valueOf(jp, row, S());
  assert.equal(v.kind, 'div');
  assert.equal(v.v, row.usd.chg['1M']);
  assert.equal(v.t, Math.max(-1, Math.min(1, row.usd.chg['1M'] / J.SPAN.usd['1M'])));
  v = J.valueOf(jp, row, S({ layer: 'gold', win: '3M' }));
  assert.equal(v.v, row.gold.chg['3M']);
  v = J.valueOf(jp, row, S({ smode: 'state' }));
  assert.equal(v.state, row.usd.state);
  assert.equal(v.text, J.PLAIN[row.usd.state]);
  assert.equal(J.valueOf(CBY.VEN, null, S()).t, null);
  assert.match(J.valueOf(CBY.VEN, null, S()).note, /no quote/);
  // a holding-steady country has its own colour, apart from a mixed one and from an unrated one
  const p = J.PALETTES.rg;
  assert.equal(J.fill({ t: 0, kind: 'state', state: 'STEADY' }, 'rg'), p.steady);
  assert.equal(J.fill({ t: 0, kind: 'state', state: 'MIXED' }, 'rg'), p.mid);
  assert.equal(J.fill({ t: null }, 'rg'), p.none);
  assert.equal(J.fill({ t: 1, kind: 'state', state: 'PUMPING' }, 'rg'), p.pos);
  assert.equal(J.fill({ t: -1, kind: 'div' }, 'cb'), J.PALETTES.cb.neg);
  assert.equal(new Set([p.steady, p.mid, p.none, p.pos, p.neg]).size, 5);
  assert.deepEqual(J.legendStops(S({ smode: 'state' })).map((x) => x.label), ['Pumping', 'Rising', 'Holding steady', 'Mixed', 'Falling', 'Dumping']);
  assert.deepEqual(J.legendStops(S()).map((x) => x.label), ['−4% or less', '−2%', '0%', '+2%', '+4% or more']);
  assert.match(J.layerTitle(S({ layer: 'gold', smode: 'state' })), /against gold: pumping, holding steady, dumping/);
  // gold priced in a currency moves the other way to the currency priced in gold
  assert.ok(Math.abs(J.goldIn(25) - -20) < 1e-9 && J.goldIn(null) === null);
});

test('every country the map can draw is in the document, and the ones it cannot are dots', () => {
  for (const iso of Object.keys(WORLD.paths)) assert.ok(CBY[iso], iso + ' has an outline and no row');
  const dots = DESK.countries.filter((c) => !WORLD.paths[c.iso3]);
  assert.ok(dots.length >= 10 && dots.every((c) => Array.isArray(c.dot) && c.dot.length === 2), dots.map((c) => c.iso3).join(' '));
  const hk = J.project(CBY.HKG.dot[0], CBY.HKG.dot[1]);
  assert.ok(hk[0] > 760 && hk[0] < 800 && hk[1] > 160 && hk[1] < 200, 'Hong Kong lands on the China coast: ' + hk);
});

test('the three boards he asked for hold every currency of that state, strongest first', () => {
  for (const layer of ['usd', 'gold']) {
    const b = J.boards(DESK, BY, layer), st = DESK.counts.states[layer].currencies;
    assert.equal(b.pumping.length, st.pumping);
    assert.equal(b.steady.length, st.steady);
    assert.equal(b.dumping.length, st.dumping);
    assert.ok(b.pumping.every((r) => r[layer].state === 'PUMPING') && b.dumping.every((r) => r[layer].state === 'DUMPING') && b.steady.every((r) => r[layer].state === 'STEADY'));
    const m = (r) => r[layer].chg['1M'];
    for (let i = 1; i < b.pumping.length; i++) assert.ok(m(b.pumping[i - 1]) >= m(b.pumping[i]), layer + ' pumping order');
    for (let i = 1; i < b.dumping.length; i++) assert.ok(m(b.dumping[i - 1]) <= m(b.dumping[i]), layer + ' dumping order');
    const all = ['pumping', 'steady', 'dumping', 'rising', 'falling', 'mixed'].reduce((n, k) => n + b[k].length, 0);
    assert.equal(all, DESK.currencies.filter((r) => r[layer] && r[layer].state && !(layer === 'usd' && r.is_dollar)).length);
  }
  assert.match(SCRIPT, /"Show all " \+ rows\.length/, 'a board that shows eight opens its whole list');
});

test('the table is whole, by country or by currency, sorts both ways on every column and saves as a file', () => {
  for (const unit of ['country', 'ccy']) {
    const st = S({ unit }), cols = J.columns(st), rows = J.tableRows(DESK, BY, unit);
    assert.equal(rows.length, unit === 'country' ? 184 : DESK.currencies.length);
    assert.deepEqual(cols.slice(3, 10).map((c) => c.t), J.WINDOWS);
    for (const c of cols) {
      const down = J.sortRows(rows, c, 'desc'), up = J.sortRows(rows, c, 'asc');
      assert.equal(down.length, rows.length, c.k);
      const held = (list) => list.filter((x) => { const v = c.get(x); return !(v == null || v === ''); });
      const a = held(down).map((x) => c.get(x)), z = held(up).map((x) => c.get(x));
      for (let i = 1; i < a.length; i++) assert.ok(c.text ? String(a[i - 1]).localeCompare(String(a[i])) >= 0 : a[i - 1] >= a[i], unit + ' ' + c.k + ' descending');
      for (let i = 1; i < z.length; i++) assert.ok(c.text ? String(z[i - 1]).localeCompare(String(z[i])) <= 0 : z[i - 1] <= z[i], unit + ' ' + c.k + ' ascending');
      // a row that holds nothing for the column is last either way
      const firstNone = down.findIndex((x) => { const v = c.get(x); return v == null || v === ''; });
      if (firstNone >= 0) assert.ok(down.slice(firstNone).every((x) => { const v = c.get(x); return v == null || v === ''; }), c.k);
    }
    const csv = J.toCsv(J.sortRows(rows, cols[5], 'desc'), cols).split('\n');
    assert.equal(csv.length, rows.length + 1);
    assert.equal(csv[0].match(/("[^"]*"|[^,]+)/g).length, cols.length, 'a heading with a comma in it is quoted');
    assert.ok(/Pumping|Dumping|Holding steady|Falling|Rising|Mixed/.test(csv.slice(1).join('\n')), 'a state is written as its name');
  }
  assert.deepEqual(J.nextSort({ key: 'm1M', dir: 'desc' }, 'm1M'), { key: 'm1M', dir: 'asc' });
  assert.deepEqual(J.nextSort({ key: 'm1M', dir: 'desc' }, 'name', true), { key: 'name', dir: 'asc' });
  // the other layer sits beside the chosen one
  assert.ok(J.columns(S()).some((c) => c.t === 'Gold 1M') && J.columns(S({ layer: 'gold' })).some((c) => c.t === 'Dollar 1M'));
});

test("the page checks the engine: gold in a currency is gold in dollars times the currency's quote", () => {
  const chk = J.checkGold(DESK);
  assert.ok(chk.n >= 100 && chk.ok === chk.n, JSON.stringify(chk));
  const bent = JSON.parse(JSON.stringify(DESK));
  bent.currencies.find((r) => r.ccy === 'JPY').gold.px *= 1.01;
  const bad = J.checkGold(bent);
  assert.equal(bad.ok, bad.n - 1);
  assert.equal(bad.who, 'JPY');
  // and the three moves chain: against gold = against the dollar carried by the dollar's own move against gold
  for (const r of DESK.currencies) {
    if (r.is_dollar) continue;
    for (const w of ['1M', '3M', '1Y']) {
      if (!num(r.usd.chg[w]) || !num(r.gold.chg[w]) || !num(BY.USD.gold.chg[w])) continue;
      const chained = ((1 + r.usd.chg[w] / 100) * (1 + BY.USD.gold.chg[w] / 100) - 1) * 100;
      assert.ok(Math.abs(chained - r.gold.chg[w]) < 0.6, r.ccy + ' ' + w + ': ' + chained.toFixed(2) + ' against ' + r.gold.chg[w]);
    }
  }
});

test("a currency's own document carries its history without a hole", () => {
  const j = FX.currencies.JPY, u = FX.currencies.USD;
  assert.equal(j.schema, 'dollar-desk-currency.v1');
  assert.equal(j.daily.d.length, j.daily.usd_per.length);
  assert.equal(j.daily.d.length, j.daily.oz_per.length);
  assert.ok(j.daily.d.length > 700 && j.daily.oz_per.every(num) && j.monthly.d.length > 150);
  assert.equal(j.daily.d[j.daily.d.length - 1], BY.JPY.date);
  assert.ok(Math.abs(j.daily.usd_per[j.daily.usd_per.length - 1] - BY.JPY.usd_per) < 1e-9);
  assert.ok(Math.abs(u.daily.usd_per[u.daily.usd_per.length - 1] - DESK.dollar.dxy.last) < 1e-3, "the dollar's own document is the index");
  assert.equal(J.fmtQuote(25825), '25,825.0');
  assert.equal(J.fmtQuote(159.566), '159.57');
  assert.equal(J.fmtQuote(1.0935), '1.0935');
  assert.equal(J.fmtQuote(0.0062671), '0.006267');
  assert.equal(J.fmtPct(-9.16), '−9.16%');
});

test('a phone: a wide table scrolls inside its own box and a grid column may shrink', () => {
  assert.match(J.CSS, /\.dm-x\{overflow-x:auto;max-width:100%/);
  assert.match(J.CSS, /\.dm-cols>div\{min-width:0\}/);
  assert.match(J.CSS, /\.dm-boards\{display:grid;grid-template-columns:repeat\(3,minmax\(0,1fr\)\)/);
  assert.match(J.CSS, /@media \(max-width:820px\)\{[^@]*\.dm-boards,\.dm-cols\{grid-template-columns:minmax\(0,1fr\)\}/);
  assert.equal((SCRIPT.match(/<table class='dm-t/g) || []).length, (SCRIPT.match(/<div class='dm-x'><table class='dm-t/g) || []).length, 'every table is drawn inside its scroll box');
});
