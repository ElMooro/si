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
  // 2026-11-29, later: "the Dollar icon should open on the map first with my indexes. map on top, index below it" - one page.
  // The map is the first thing inside his desk's own scroll box, and is put back there whenever the desk rewrites the box.
  assert.match(SCRIPT, /if \(macroBody\) macroBody\.insertBefore\(host, macroBody\.firstChild\); else content\.appendChild\(host\);/);
  assert.match(SCRIPT, /new win\.MutationObserver\(function \(\) \{ if \(host\.parentNode !== macroBody \|\| macroBody\.firstChild !== host/);
  assert.match(SCRIPT, /if \(show && lastTop\) macroBody\.scrollTop = lastTop;/, 'his place on the page is kept when the desk redraws');
  // #macro-body stays the scroll box and the root his cards lazy-load against: the map never restyles, hides or writes into it
  assert.ok(!/macroBody\.style\./.test(SCRIPT), 'his view is never restyled or hidden');
  assert.ok(!/macro-body["']\)\.innerHTML|macroBody\.innerHTML|macroBody\.remove\b|macroBody\.className/.test(SCRIPT), 'the map never writes into his view');
  assert.ok(!/#macro-body[^{}]*\{[^}]*(overflow|height|display|flex)/.test(J.CSS), 'the scroll box keeps its own overflow and height');
  assert.ok(!/#dw-view\{[^}]*(overflow|flex:)/.test(J.CSS), 'the map does not scroll on its own: one page');
  // his cards keep the width they had (80vw, at most 1000px, less the box's padding) while the map takes the whole page
  assert.match(J.CSS, /#macro-body\.dw-has-map>:not\(#dw-view\)\{max-width:min\(964px,calc\(80vw - 36px\)\);margin-left:auto;margin-right:auto\}/);
  assert.match(J.CSS, /@media \(max-width:820px\)\{#macro-body\.dw-has-map>:not\(#dw-view\)\{max-width:none\}/);
  // searching his desk folds the map away so the results are where he looks; it can be hidden, and that is remembered
  assert.match(SCRIPT, /var show = !hidden && !searching\(\);/);
  assert.match(SCRIPT, /win\.localStorage\.setItem\(MAP_STORE, hidden \? "hidden" : "shown"\)/);
  assert.match(SCRIPT, /jh-reskin-skip/, "the site's recolouring leaves the data colours alone");
  assert.match(SCRIPT, /data-dwgo='indexes'[^>]*>\S+ Dollar indexes/);
  assert.match(SCRIPT, /data-dwgo='map'[^>]*>\S+ World map</);
  assert.deepEqual(J.LAYERS.map((l) => l[0]), ['usd', 'gold', 'idx', 'short', 'cot'], 'what he had first, what he asked for after');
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
    if (r.is_dollar || r.monthly) continue;           // a monthly currency is measured over its own months, not the dollar's days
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

/* ---------------------------------------------------------------------------------------------------------------------------------
   Khalid 2026-11-29, later: "map should show dollar shortage and also all the different dollar index and data in fred should show
   up on the map". */
const FRED = DESK.fred, GAUGES = DESK.shortage.gauges, SWAPS = DESK.shortage.swaps, HOLDERS = DESK.shortage.holders;
const CATALOG_SOURCE = read('chart-pro.html');

test('every card of his desk is on the map: 103 series in 9 families, with his titles', () => {
  assert.equal(DESK.version, '1.2.0');
  assert.equal(FRED.cards, 103);
  assert.equal(FRED.families.length, 9);
  const ids = FRED.families.flatMap((f) => f.ids);
  assert.equal(new Set(ids).size, 103);
  assert.deepEqual(FRED.missing, []);
  for (const id of ids) {
    const s = FRED.series[id];
    assert.ok(CATALOG_SOURCE.includes('"' + id + '","' + s.title + '"'), id + ' carries the title of its card');
    assert.ok(num(s.last) && /^\d{4}-\d\d-\d\d$/.test(s.date) && s.spark.length >= 2, id);
    for (const h of ['D', 'W', 'M', 'Q', 'Y']) assert.ok(s.chg[h] === null || num(s.chg[h]), id + ' ' + h);
  }
  // a family the desk calls ended has stopped printing
  for (const f of FRED.families.filter((x) => x.ended)) for (const id of f.ids) assert.equal(FRED.series[id].ended, true, id);
  // the table under the map: the desk's order, or both ways on any column, a series without the figure last both ways
  const fam = FRED.families[4];                                      // annual: no week, month or quarter
  assert.deepEqual(J.fredRows(FRED, fam, null).map((r) => r.id), fam.ids);
  for (const f of FRED.families) {
    for (const key of ['title', 'last', 'date', 'W', 'M', 'Q', 'Y']) {
      const down = J.fredRows(FRED, f, { key, dir: 'desc' }), up = J.fredRows(FRED, f, { key, dir: 'asc' });
      assert.equal(down.length, f.ids.length);
      const get = (r) => (key === 'title' ? r.s.title : key === 'last' ? r.s.last : key === 'date' ? r.s.date : r.s.chg[key]);
      const have = down.filter((r) => get(r) != null);
      for (let i = 1; i < have.length; i++) assert.ok(get(have[i - 1]) >= get(have[i]), f.name + ' ' + key);
      assert.deepEqual(up.filter((r) => get(r) != null).map(get), have.map(get).reverse());
      assert.ok(down.slice(have.length).every((r) => get(r) == null) && up.slice(have.length).every((r) => get(r) == null), 'no figure goes last both ways');
    }
  }
  assert.ok(J.MAIN_IDX.every((x) => FRED.series[x[0]] && FRED.series[x[0]].basket));
});

test('the dollar indexes on the map: a basket is the countries of its currencies, coloured by the move or by the weight', () => {
  const dxy = J.basketFor(DESK, 'calc:dxy');
  assert.deepEqual(dxy.members.map((m) => [m.ccy, m.w]), [['EUR', 57.6], ['JPY', 13.6], ['GBP', 11.9], ['CAD', 9.1], ['SEK', 4.2], ['CHF', 3.6]]);
  const st = S({ layer: 'idx', idx: 'calc:dxy' });
  const members = DESK.countries.filter((c) => !J.valueOf(c, J.rowOf(c, BY), st, DESK).off);
  assert.equal(members.length, 26, 'the 21 members of the euro area and the five others');
  assert.ok(!members.some((c) => ['MNE', 'XKX', 'USA'].includes(c.iso3)), 'not everyone who uses the euro, and not the dollar itself');
  const jp = J.valueOf(CBY.JPN, BY.JPY, st, DESK);
  assert.equal(jp.v, BY.JPY.usd.chg['1M']);
  assert.equal(jp.w, 13.6);
  assert.match(jp.note, /13\.6% of DXY/);
  assert.equal(J.valueOf(CBY.BRA, BY.BRL, st, DESK).off, true);
  // what each member did to the index: its weight times its move, the other way
  const c = J.contrib(dxy, BY, '1M');
  assert.ok(Math.abs(c.total - dxy.members.reduce((a, m) => a - m.w / 100 * BY[m.ccy].usd.chg['1M'], 0)) < 1e-9);
  assert.ok(Math.sign(c.total) === Math.sign(DESK.dollar.dxy.chg['1M']), 'the members weighted move the way the rebuilt index did');
  // the Fed's 26 weights add to 100; the advanced seven and the emerging nineteen are the same list split in two
  const sum = (k) => DESK.baskets[k].members.reduce((a, m) => a + m.w, 0);
  assert.ok(Math.abs(sum('broad') - 100) < 0.002 && Math.abs(sum('afe') - 100) < 0.01 && Math.abs(sum('eme') - 100) < 0.01);
  assert.equal(DESK.baskets.afe.members.length + DESK.baskets.eme.members.length, DESK.baskets.broad.members.length);
  assert.equal(J.basketFor(DESK, 'RTWEXBGS'), DESK.baskets.broad, 'the real monthly index has the daily one\'s basket');
  // an ended index has no move today: its members are coloured by weight, or all alike where the weights are not carried
  const g10 = S({ layer: 'idx', idx: 'TWEXMTHY' });
  assert.equal(J.byWeight(DESK, g10), true);
  const de = J.valueOf(CBY.DEU, BY.EUR, g10, DESK);
  assert.equal(de.kind, 'seq');
  assert.equal(de.text, '20.8%');
  assert.equal(J.valueOf(CBY.ESP, BY.EUR, g10, DESK).off, true, 'Spain was not one of the ten');
  assert.equal(J.valueOf(CBY.JPN, BY.JPY, S({ layer: 'idx', idx: 'DTWEXM' }), DESK).text, '');
  assert.match(J.layerTitle(g10, DESK), /what it was made of/);
  // one currency's rate is a basket of one; a BIS series has none and says so
  assert.deepEqual(J.basketFor(DESK, 'DEXJPUS').members.map((m) => m.iso), [['JPN']]);
  assert.equal(J.basketFor(DESK, 'RBUSBIS'), null);
  assert.match(J.NO_BASKET[FRED.series.RBUSBIS.no_basket], /BIS weighs 64 economies/);
  assert.match(J.layerTitle(S({ layer: 'idx', idx: 'RBUSBIS' }), DESK), /no basket of currencies to draw/);
  assert.equal(FRED.series.RTWVDCA684NMFRBDAL.no_basket, 'state');
});

test('dollar shortage on the map: swap lines by central bank, Treasuries by country', () => {
  const now = S({ layer: 'short', short: 'swaps' }), peak = S({ layer: 'short', short: 'peak' }), held = S({ layer: 'short', short: 'holders' });
  const ecb = SWAPS.banks.find((b) => b.ccy === 'EUR'), boj = SWAPS.banks.find((b) => b.ccy === 'JPY');
  assert.equal(SWAPS.banks.length, 11);
  assert.ok(Math.abs(SWAPS.now - SWAPS.banks.reduce((a, b) => a + b.now, 0)) < 1);
  assert.equal(SWAPS.drawing, SWAPS.banks.filter((b) => b.now > 0).length);
  const de = J.valueOf(CBY.DEU, BY.EUR, now, DESK), fr = J.valueOf(CBY.FRA, BY.EUR, now, DESK);
  assert.equal(de.v, ecb.now);
  assert.equal(de.kind, 'seq');
  assert.equal(de.one, 'DEU');
  assert.equal(fr.one, 'DEU', 'the euro area\'s figure is written once, not on every member');
  assert.equal(J.valueOf(CBY.MNE, BY.EUR, now, DESK).off, true, 'Montenegro uses the euro and has no line');
  const jp = J.valueOf(CBY.JPN, BY.JPY, now, DESK);
  assert.equal(boj.now, 0);
  assert.equal(jp.kind, 'line');
  assert.match(jp.note, /a standing swap line, nothing drawn now/);
  assert.equal(J.valueOf(CBY.JPN, BY.JPY, peak, DESK).v, boj.peak.usd);
  assert.equal(J.valueOf(CBY.BRA, BY.BRL, now, DESK).off, true);
  assert.ok(J.usdTone(1e6) < J.usdTone(1e8) && J.usdTone(1e8) < J.usdTone(1e10) && J.usdTone(1e11) === 1 && J.usdTone(0) === 0);
  assert.deepEqual([117e6, 1e6, 225.839e9, 5.4e9, 60000].map(J.fmtUsd), ['$117 m', '$1.0 m', '$226 bn', '$5.4 bn', '$60 k']);
  assert.equal(J.legendStops(now, DESK).length, 5);
  // Treasuries: the change over twelve months, in Treasury's own names
  const hj = HOLDERS.rows.find((r) => r.iso3 === 'JPN');
  const vj = J.valueOf(CBY.JPN, BY.JPY, held, DESK);
  assert.equal(vj.v, hj.pct_12m);
  assert.equal(vj.kind, 'div');
  assert.ok(Math.abs(vj.t - Math.max(-1, Math.min(1, hj.pct_12m / 20))) < 1e-12);
  assert.equal(J.valueOf(CBY.AFG, BY.AFN, held, DESK).off, true);
  assert.equal(HOLDERS.rows.length, 24);
  assert.deepEqual(HOLDERS.rows.filter((r) => !CBY[r.iso3]).map((r) => r.name).sort(), ['Bermuda', 'Cayman Islands'], 'the two island centres are listed, not drawn');
  for (const r of HOLDERS.rows) assert.ok(Math.abs(r.pct_12m - r.chg_12m / (r.bn - r.chg_12m) * 100) < 0.01, r.name);
  assert.match(J.layerTitle(held, DESK), /Treasuries held by country/);
});

test('the dollar-shortage measures: his three ECB measures lead under the ECB\'s own titles, then the Federal Reserve\'s', () => {
  const groups = J.gaugeGroups(GAUGES);
  assert.deepEqual(groups[0].ids, ['AUX_EURUSD', 'AUX_FX_EA', 'AUX_FX_NONEA']);
  assert.deepEqual(groups[0].ids.map((id) => J.gaugeName(GAUGES, id)), ['EUR/USD reference rate', 'Claims on euro-area residents in foreign currency', 'Claims on non-euro-area residents in foreign currency']);
  const all = groups.flatMap((g) => g.ids);
  assert.equal(all.length, 15);
  assert.equal(new Set(all).size, 15);
  assert.deepEqual(all.slice().sort(), Object.keys(GAUGES.measures).sort());
  assert.equal(J.gaugeName(GAUGES, 'FED_SWAPS'), GAUGES.measures.FED_SWAPS.short);
  // the eight cards of his desk's own dollar-shortage family read the same document: the same figure on the same day
  for (const id of FRED.families[1].ids) {
    const m = GAUGES.measures[id.split('/')[1]], s = FRED.series[id];
    assert.equal(s.date, m.date, id);
    assert.ok(Math.abs(s.last - m.value) <= 1e-6 * Math.max(1, Math.abs(m.value)), id);
  }
  // a lending line is placed by its share of its record, never by its rank among its own idle weeks
  const sw = J.gaugePlace(GAUGES.measures.FED_SWAPS);
  assert.match(sw.text, /^under 0\.1% of its record, \$583\.1 bn on Dec 17, 2008$/);
  assert.equal(sw.hot, false);
  assert.deepEqual(J.gaugePlace({ part: 'backstop', value: 120, high: [583.135, '2008-12-17'], unit: 'usd_bn', status: 'current' }).hot, true);
  assert.match(J.gaugePlace(GAUGES.measures.USD_TED).text, /^ended Jan 21, 2022$/);
  assert.deepEqual(J.gaugePlace({ worse: 'lower', pctile: 6.9, start: '2007-10-03', status: 'current' }), { text: 'lower than 93% of its readings since 2007', hot: true });
  assert.deepEqual(J.gaugePlace({ worse: null, pctile: 96.8, start: '1999-01-01', status: 'current' }), { text: 'higher than 97% of its readings since 1999', hot: false });
  assert.deepEqual([J.gfmt('usd_bn', 0.145), J.gfmt('eur_bn', 522.139), J.gfmt('bp', 5), J.gfmt('idx', 123.5978), J.gfmt('usd', 1.0957), J.gfmt('usd_bn', -29.306, true), J.gfmt('idx', 2.4818, true)],
    ['$0.145 bn', '€522.1 bn', '5 bp', '123.60', '1.0957', '−$29.3 bn', '+2.48']);
});

test('a country\'s sheet says what the dollar side knows about it', () => {
  const jp = J.dollarFacts(DESK, CBY.JPN);
  assert.deepEqual(jp.map((f) => f.small.split(' · ')[0]), ['In the dollar indexes', 'Fed swap line', 'Treasuries held', 'FRED']);
  assert.match(jp[0].big + ' ' + jp[0].em, /DXY 13\.6% Fed broad 5\.2% · Fed advanced 10\.5%/);
  assert.equal(jp[3].card, 'DEXJPUS');
  assert.equal(J.dollarFacts(DESK, CBY.DEU).find((f) => f.card).card, 'DEXUSEU');
  assert.deepEqual(J.dollarFacts(DESK, CBY.AFG), []);
  assert.deepEqual(J.dollarFacts(DESK, CBY.MEX).map((f) => f.small.split(' · ')[0]), ['In the dollar indexes', 'Fed swap line', 'Treasuries held']);
});

test('a document from before the indexes and the shortage were added still draws the two layers it has', () => {
  const OLD = Object.assign({}, DESK);
  delete OLD.fred; delete OLD.baskets; delete OLD.shortage;
  assert.equal(J.basketFor(OLD, 'calc:dxy'), null);
  assert.equal(J.valueOf(CBY.JPN, BY.JPY, S({ layer: 'idx', idx: 'calc:dxy' }), OLD).off, true);
  assert.equal(J.valueOf(CBY.JPN, BY.JPY, S({ layer: 'short', short: 'swaps' }), OLD).off, true);
  assert.deepEqual(J.gaugeGroups(undefined), []);
  assert.deepEqual(J.dollarFacts(OLD, CBY.JPN), []);
  assert.equal(J.valueOf(CBY.JPN, BY.JPY, S(), OLD).v, BY.JPY.usd.chg['1M']);
  assert.ok(!/dollar series of your desk|dollar-shortage measures/.test(J.statusLine(OLD)));
  assert.match(J.statusLine(DESK), /<b>103<\/b> dollar series of your desk/);
  assert.match(SCRIPT, /function has\(layer\) \{ return layer === "idx" \? !!\(doc && doc\.fred && doc\.baskets\) : layer === "short" \? !!\(sh\(\)\.swaps \|\| sh\(\)\.holders\) : true; \}/);
  assert.match(SCRIPT, /id='dm-short-wait'/);
  assert.match(SCRIPT, /id='dm-fred-wait'/);
});

test('a phone: the bar above the map is one row, the measures two to a row', () => {
  assert.match(J.CSS, /@media \(max-width:820px\)\{[^@]*#dw-tabs\{flex-wrap:nowrap;overflow-x:auto/);
  assert.match(J.CSS, /@media \(max-width:820px\)\{[^@]*\.dm-gauges\{grid-template-columns:repeat\(2,minmax\(0,1fr\)\)\}/);
  assert.match(J.CSS, /@media \(max-width:820px\)\{[^@]*#dw-tabs \.dw-chips\{display:none\}/);
});

/* ---------------------------------------------------------------------------------------------------------------------------------
   Khalid 2026-11-29, later still: "Yes" - refresh the BIS exchange-rate file so the countries with no quote can be shown monthly. */
test('a currency no price bank quotes is drawn from the BIS month-ends: a month and more, never a day or a week', () => {
  const monthly = DESK.currencies.filter((r) => r.monthly);
  assert.deepEqual(monthly.map((r) => r.ccy), DESK.monthly.drawn.map((x) => x.ccy));
  assert.equal(monthly.length, 9);
  assert.equal(DESK.counts.countries_monthly, 9);
  assert.equal(DESK.counts.countries_with_a_quote + DESK.counts.countries_blank, 184);
  const none = DESK.countries.filter((c) => c.how === 'none');
  assert.equal(none.length, 16);
  for (const c of none) assert.equal(!!c.monthly, !c.why_blank, c.iso3 + ': drawn from the BIS or blank with its reason, never both and never neither');
  for (const r of monthly) {
    assert.equal(r.source, 'BIS');
    assert.match(r.period, /^\d{4}-\d\d$/);
    assert.ok(r.lag_months >= 1 && r.lag_months <= 6, r.ccy + ' is no older than six months');
    assert.ok(!('1D' in r.usd.chg) && !('1W' in r.usd.chg), r.ccy + ' has no day and no week');
    assert.ok(Math.abs(r.per_usd * r.usd_per - 1) < 1e-4);
    const c = CBY[r.countries[0]];
    const week = J.valueOf(c, J.rowOf(c, BY), S({ win: '1W' }), DESK), day = J.valueOf(c, J.rowOf(c, BY), S({ win: '1D' }), DESK);
    assert.equal(week.t, null);
    assert.equal(week.monthlyOnly, true);
    assert.equal(day.monthlyOnly, true);
    assert.match(week.note, /monthly prints only, from the BIS/);
    if (num(r.usd.chg['1M'])) {
      const month = J.valueOf(c, J.rowOf(c, BY), S(), DESK);
      assert.equal(month.v, r.usd.chg['1M']);
      assert.ok(month.note.includes('month-end to month-end to ' + J.monthOf(r.period) + ' (BIS)'), 'the figure says which month it is');
    }
  }
  // the fixed ones are read as holding steady, as a fixed daily quote is
  assert.equal(BY.AZN.usd.state, 'STEADY');
  assert.equal(BY.AZN.usd.fixed, true);
  assert.equal(J.valueOf(CBY.AZE, BY.AZN, S({ smode: 'state' }), DESK).state, 'STEADY');
  // the ones the BIS itself stopped printing stay blank, and say why
  assert.match(CBY.IRN.why_blank, /BIS's last month-end for it is May 2024 .*too old to draw/);
  assert.match(CBY.PRK.why_blank, /the BIS publishes no rate for it/);
  assert.match(CBY.VEN.why_blank, /in the old VEF/);
  assert.equal(J.rowOf(CBY.IRN, BY), null);
  assert.equal(J.monthOf('2026-09'), 'Sep 2026');
  assert.match(J.statusLine(DESK), /<b>9<\/b> of the countries from the BIS's month-ends/);
  // its own document has month-ends only, and the page draws every range from them
  const doc = FX.currencies.BYN;
  assert.equal(doc.monthly_only, true);
  assert.equal(doc.daily.d.length, 0);
  assert.ok(doc.monthly.d.length > 300 && doc.monthly.d[doc.monthly.d.length - 1] === BY.BYN.date);
  assert.match(SCRIPT, /var hist = \(S\.range === "ALL" \|\| cd\.monthly_only\) \? cd\.monthly : cd\.daily/);
  // a day or a week is hatched for them, never painted as a move of nothing
  assert.match(SCRIPT, /\|\| val\.monthlyOnly \? "url\(#dm-hatch\)" : fill\(val, S\.palette\)/);
  // the strongest and the weakest are picked among currencies measured on the same days
  assert.match(SCRIPT, /&& !r\.monthly; \}\);/);
});


test('Positioning: the COT desk\'s currency futures on the Dollar map, in that desk\'s own figures', () => {
  // Khalid, 2026-11-29: "add it to all these" - "Currency positioning as a new layer on the Dollar map: speculators long or short each currency, from your COT data."
  const COT = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'cot-desk-document.json.gz'))).toString());
  const K = J.cotCut(COT), doc = Object.assign({}, DESK, { cot: K });
  const fx = COT.markets.filter((m) => m.cls === 'fx' && m.core);
  assert.equal(K.n, 11);
  assert.deepEqual(Object.keys(K.rows).sort(), fx.map((m) => J.COT_CCY[m.code]).sort(), 'every leading currency future of the report has a currency; the two cross rates have none');
  assert.equal(K.date, COT.report_date);
  assert.equal(K.rows.EUR.code, '099741');
  assert.equal(K.rows.USD.name, 'US Dollar Index');
  for (const ccy of Object.keys(K.rows)) assert.ok(CBY[J.COT_HOME[ccy]] && (CBY[J.COT_HOME[ccy]].ccy === ccy), ccy + ': the figure is written once, on a country that has that currency');
  // net position as a share of open interest: the desk's own pct, for whoever is chosen
  for (const [who] of J.COT_WHO) {
    const g = K.rows.JPY.g[who], v = J.cotValue(CBY.JPN, S({ layer: 'cot', cotWho: who, cotM: 'pct' }), doc);
    assert.equal(v.v, g.pct, who);
    assert.equal(v.text, J.fmtPct(g.pct, 0));
    assert.equal(v.t, Math.max(-1, Math.min(1, g.pct / 40)));
    assert.ok(v.note.includes(g.net >= 0 ? 'net long' : 'net short') && v.note.includes('of open interest'));
  }
  const lf = K.rows.EUR.g.lf;
  assert.equal(J.cotValue(CBY.DEU, S({ layer: 'cot', cotWho: 'lf', cotM: 'rank' }), doc).v, lf.p['3y']);
  assert.equal(J.cotValue(CBY.DEU, S({ layer: 'cot', cotWho: 'lf', cotM: 'rank' }), doc).t, (lf.p['3y'] - 50) / 50);
  assert.equal(J.cotValue(CBY.DEU, S({ layer: 'cot', cotWho: 'lf', cotM: 'd4' }), doc).v, lf.d4_pct);
  // countries that share a currency share its colour; the United States and dollar users are the US Dollar Index future
  const fr = J.cotValue(CBY.FRA, S({ layer: 'cot', cotWho: 'nc', cotM: 'pct' }), doc), de = J.cotValue(CBY.DEU, S({ layer: 'cot', cotWho: 'nc', cotM: 'pct' }), doc);
  assert.ok(fr.v === de.v && fr.one === 'DEU' && de.one === 'DEU');
  const us = J.cotValue(CBY.USA, S({ layer: 'cot', cotWho: 'nc', cotM: 'pct' }), doc);
  assert.equal(us.v, K.rows.USD.g.nc.pct);
  assert.match(us.note, /the US Dollar Index future/);
  assert.equal(J.cotValue(CBY.ECU, S({ layer: 'cot', cotWho: 'nc', cotM: 'pct' }), doc).v, us.v, 'Ecuador uses the dollar');
  // a currency with no future in the report is left alone, with the reason; nothing is inferred from a neighbour
  const cn = J.cotValue(CBY.CHN, S({ layer: 'cot', cotWho: 'nc', cotM: 'pct' }), doc);
  assert.ok(cn.t === null && cn.off && /no future on its currency/.test(cn.note));
  const coloured = DESK.countries.filter((c) => J.cotValue(c, S({ layer: 'cot', cotWho: 'nc', cotM: 'pct' }), doc).t !== null);
  assert.equal(coloured.length, DESK.countries.filter((c) => K.rows[c.ccy]).length);
  assert.ok(coloured.length >= 35);
  // before the document is read, and when it cannot be, the layer says so and colours nothing
  assert.match(J.cotValue(CBY.JPN, S({ layer: 'cot', cotWho: 'nc', cotM: 'pct' }), DESK).note, /reading the COT desk's document/);
  assert.match(J.cotValue(CBY.JPN, S({ layer: 'cot', cotWho: 'nc', cotM: 'pct', cotErr: true }), DESK).note, /could not be read/);
  assert.equal(J.cotCut(null), null);
  assert.equal(J.cotCut({ markets: [] }), null);
  // title and legend
  assert.match(J.layerTitle(S({ layer: 'cot', cotWho: 'nc', cotM: 'pct' }), doc), /^Positioning in currency futures: large speculators, net position as a share of open interest · positions of Nov 17, 2026$/);
  assert.deepEqual(J.legendStops(S({ layer: 'cot', cotM: 'pct' }), doc).map((x) => x.t), [-1, -0.5, 0, 0.5, 1]);
  assert.match(J.legendStops(S({ layer: 'cot', cotM: 'rank' }), doc)[4].label, /100 \(highest\)/);
  // the page: the layer reads the COT desk's document only when it is chosen, and the desk's own layers are as they were
  assert.ok(SCRIPT.includes('var COT_DOC = "data/cot-desk.json"') && SCRIPT.includes('if (S.layer !== "cot" || doc.cot || S.cotBusy || S.cotErr) return;'));
  assert.equal(SCRIPT.split('getJson(COT_DOC)').length, 2, 'one place asks for it');
  assert.ok(SCRIPT.includes("href='/cot-extremes.html'"), 'the table links to the COT desk itself');
  assert.equal(J.valueOf(CBY.JPN, BY.JPY, S({ layer: 'usd' }), doc).v, BY.JPY.usd.chg['1M'], 'against the dollar is untouched');
});
