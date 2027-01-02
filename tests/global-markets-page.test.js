'use strict';
// The Global Markets desk (global-markets.html + jh-global-markets.js), on a real run of the engine cut by its dry run (ops 7032).
// Khalid, 2026-11-28: "track different global stock market performances and their bonds also. and identify the catalyst behind the
// boom or dump and the major stocks leading the boom or the bust. cover as many countries as possible and also display a global map
// visual that shows every stock market performace, bond market, sovereign cds, sovereign ciss . call it global markets".
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const J = require('../jh-global-markets.js');
const FX = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'global-markets.json.gz'))).toString());
const DESK = FX.desk, BY = Object.fromEntries(DESK.countries.map((c) => [c.iso3, c]));
const WORLD = JSON.parse(read('assets/cds-world.json'));
const PAGE = read('global-markets.html'), SCRIPT = read('jh-global-markets.js');
const S = (over) => Object.assign({ layer: 'stocks', win: '1W', basis: 'usd', smode: 'move', bmode: 'chg', cmode: 'lvl', imode: 'sov', ipct: false, palette: 'rg', why: '1W' }, over);
const num = (v) => typeof v === 'number' && Number.isFinite(v);

test('the page is called Global markets and holds every part he asked for', () => {
  assert.match(PAGE, /<title>Global markets · JustHodl\.AI<\/title>/);
  assert.match(PAGE, /<h1>🌍 Global markets<\/h1>/);
  for (const id of ['gm-host', 'gm-status', 'gm-glance', 'gm-bar', 'gm-map', 'gm-legend', 'gm-sheet', 'gm-board', 'gm-board-body', 'gm-regions-body', 'gm-tools', 'gm-table-body', 'gm-method-body', 'gm-tip']) {
    assert.equal(PAGE.split('id="' + id + '"').length, 2, id);
  }
  const heads = [...PAGE.matchAll(/<h2>([^<]+)/g)].map((m) => m[1].trim());
  assert.deepEqual(heads, ['At a glance', 'The world map', 'Country sheet', 'Booming and dumping', 'Regions', 'Every country', 'How it is measured, and where it is read']);
  // blocks the page fills itself are marked so the site's section numbering leaves them alone; headed sections get their number
  assert.equal(PAGE.split('data-jh-chrome="1"').length - 1, 11);
  // its own script, then the site's three; nothing is loaded from another host
  const scripts = [...PAGE.matchAll(/<script[^>]*src="([^"]+)"/g)].map((m) => m[1]);
  assert.deepEqual(scripts.map((s) => s.split('?')[0]), ['/jh-global-markets.js', '/jh-nav-drawer.js', '/jh-page-ai.js', '/sidebar.js']);
  assert.ok(!/https?:\/\/(?!www\.w3\.org)/.test(PAGE.replace(/xmlns='http:\/\/www\.w3\.org\/2000\/svg'/g, '')), 'no outside address in the page');
  assert.ok(SCRIPT.includes('jh-reskin-skip'), 'the data colours are kept from the site build\'s recolouring');
  assert.deepEqual(J.KEYS, { desk: 'data/global-markets-desk.json', country: 'data/global-markets/', world: 'assets/cds-world.json' });
  assert.deepEqual(J.LAYERS.map((l) => l[1]), ['Stocks', 'Bonds', 'Sovereign CDS', 'Sovereign CISS']);
  assert.deepEqual(J.WINDOWS, DESK.windows);
});

test('the map: every country of the document is an outline, a dot, or named beside the map', () => {
  const none = DESK.countries.filter((c) => !WORLD.paths[c.iso3]).map((c) => c.iso3);
  assert.ok(none.includes('HKG') && none.includes('SGP'));
  for (const iso of ['HKG', 'SGP']) assert.ok(J.DOTS[iso], iso + ' is drawn as a dot');
  // the dots are placed by the projection the outlines were drawn with: a known country lands on its own centroid
  for (const [iso, lon, lat] of [['TWN', 121.0, 23.7], ['ISL', -18.6, 65.0], ['LKA', 80.7, 7.6], ['CYP', 33.2, 35.0]]) {
    const p = J.project(lon, lat), c = WORLD.centroids[iso];
    assert.ok(Math.abs(p[0] - c[0]) < 4 && Math.abs(p[1] - c[1]) < 4, iso + ' ' + p.map((x) => x.toFixed(1)) + ' against ' + c);
  }
  const hk = J.project(J.DOTS.HKG[0], J.DOTS.HKG[1]), cn = WORLD.centroids.CHN;
  assert.ok(hk[0] > cn[0] && hk[1] > cn[1] && hk[0] < 960 && hk[1] < 415, 'Hong Kong sits south-east of China\'s middle');
  for (const [k, v] of Object.entries(J.VIEWS)) assert.ok(v[1][0] >= 0 && v[1][1] >= 0 && v[1][0] + v[1][2] <= 960 && v[1][1] + v[1][3] <= 415, k);
  assert.ok(Object.keys(WORLD.paths).length >= 170 && WORLD.w === 960 && WORLD.h === 415);
});

test('each layer shows the document\'s own figure, coloured by its direction', () => {
  const jp = BY.JPN, de = BY.DEU;
  // stocks: the move in dollars, or in its own currency; a fund-priced market has no local index and says so
  let v = J.valueOf(jp, S());
  assert.equal(v.v, jp.stock.usd['1W']);
  assert.equal(v.t, Math.max(-1, Math.min(1, jp.stock.usd['1W'] / J.SPAN.stocks['1W'])));
  assert.equal(J.valueOf(jp, S({ basis: 'loc' })).v, jp.stock.loc['1W']);
  const fund = DESK.countries.find((c) => c.stock && c.stock.basis === 'fund');
  v = J.valueOf(fund, S({ basis: 'loc', win: '1M' }));
  assert.equal(v.v, fund.stock.usd['1M']);
  assert.match(v.note, /in dollars/);
  // boom to dump
  const rated = DESK.countries.find((c) => c.stock && c.stock.state === 'DUMPING');
  assert.deepEqual([J.valueOf(rated, S({ smode: 'state' })).t, J.valueOf(rated, S({ smode: 'state' })).text], [-1, 'Dumping']);
  const unrated = DESK.countries.find((c) => c.stock && !c.stock.state);
  if (unrated) assert.equal(J.valueOf(unrated, S({ smode: 'state' })).text, 'not rated');
  // bonds: a falling yield is a rally and takes the colour of a rising market
  const down = DESK.countries.find((c) => c.bond && c.bond.chg && c.bond.chg['1W'] < -5), up = DESK.countries.find((c) => c.bond && c.bond.chg && c.bond.chg['1W'] > 5);
  assert.ok(J.valueOf(down, S({ layer: 'bonds' })).t > 0 && J.valueOf(up, S({ layer: 'bonds' })).t < 0);
  assert.equal(J.valueOf(down, S({ layer: 'bonds' })).v, down.bond.chg['1W']);
  assert.equal(J.valueOf(de, S({ layer: 'bonds', bmode: 'lvl' })).v, de.bond.y10);
  assert.equal(J.valueOf(de, S({ layer: 'bonds', bmode: 'lvl' })).kind, 'seq');
  // CDS: the level, or the change (wider = the colour of a falling market)
  const wide = DESK.countries.filter((c) => c.cds).sort((a, b) => b.cds.bp - a.cds.bp)[0], tight = DESK.countries.filter((c) => c.cds).sort((a, b) => a.cds.bp - b.cds.bp)[0];
  assert.ok(J.valueOf(wide, S({ layer: 'cds' })).t > J.valueOf(tight, S({ layer: 'cds' })).t);
  const wider = DESK.countries.find((c) => c.cds && c.cds.chg && c.cds.chg['1M'] > 5);
  assert.ok(J.valueOf(wider, S({ layer: 'cds', cmode: 'chg', win: '1M' })).t < 0);
  // SovCISS: eleven governments; the ended ones are hatched, not coloured; CISS is the other index
  const sov = DESK.countries.filter((c) => J.valueOf(c, S({ layer: 'ciss' })).t != null).map((c) => c.iso2).sort();
  assert.deepEqual(sov, ['AT', 'BE', 'DE', 'ES', 'FI', 'FR', 'GR', 'IE', 'IT', 'NL', 'PT']);
  assert.equal(J.valueOf(BY.GBR, S({ layer: 'ciss' })).kind, 'ended');
  assert.equal(J.valueOf(BY.USA, S({ layer: 'ciss' })).t, null);
  assert.equal(J.valueOf(BY.USA, S({ layer: 'ciss', imode: 'sys' })).v, BY.USA.ciss.sys.v);
  assert.equal(J.valueOf(BY.FRA, S({ layer: 'ciss', ipct: true })).v, BY.FRA.ciss.sov.pctile);
  assert.deepEqual(J.valueOf(null, S()), { v: null, t: null, kind: 'none', text: '', note: '' });
  // colours: up and down take the palette's two hues, nothing held takes neither, a level runs from the middle to the stress hue
  const P = J.PALETTES.rg;
  assert.equal(J.fill({ t: 1, kind: 'div' }, 'rg'), P.pos);
  assert.equal(J.fill({ t: -1, kind: 'div' }, 'rg'), P.neg);
  assert.equal(J.fill({ t: 0, kind: 'div' }, 'rg'), P.mid);
  assert.equal(J.fill({ t: null }, 'rg'), P.none);
  assert.equal(J.fill({ t: 1, kind: 'seq' }, 'cb'), J.PALETTES.cb.neg);
  assert.notEqual(P.none, P.mid);
  for (const st of [S(), S({ smode: 'state' }), S({ layer: 'bonds' }), S({ layer: 'bonds', bmode: 'lvl' }), S({ layer: 'cds' }), S({ layer: 'cds', cmode: 'chg' }), S({ layer: 'ciss' }), S({ layer: 'ciss', ipct: true })]) {
    const stops = J.legendStops(st);
    assert.ok(stops.length >= 5 && stops.every((x) => x.label && num(x.t)), J.layerTitle(st));
    assert.ok(J.layerTitle(st).length > 8);
  }
});

test('the table of every country sorts both ways on every column, with a country that has no figure last either way', () => {
  const cols = J.columns(S());
  assert.deepEqual(cols.map((c) => c.t), ['Country', 'Region', 'State', '1D', '1W', '1M', '3M', '6M', 'YTD', '1Y', 'Currency 1W', '10y yield', 'Δ yield 1W', 'Policy rate', 'Rating', 'CDS', 'Δ CDS 1W',
    'SovCISS', 'CISS', 'Behind the 1W move']);
  for (const col of cols) {
    const desc = J.sortRows(DESK.countries, col, 'desc'), asc = J.sortRows(DESK.countries, col, 'asc');
    assert.equal(desc.length, DESK.countries.length);
    const has = (c) => { const v = col.get(c); return v != null && v !== ''; };
    const nd = desc.filter(has).length;
    assert.ok(desc.slice(0, nd).every(has) && !desc.slice(nd).some(has), col.t + ': nothing-held rows last, descending');
    assert.ok(asc.slice(0, nd).every(has) && !asc.slice(nd).some(has), col.t + ': nothing-held rows last, ascending');
    if (!col.text && nd > 1) {
      assert.ok(col.get(desc[0]) >= col.get(desc[nd - 1]) && col.get(asc[0]) <= col.get(asc[nd - 1]), col.t);
      assert.equal(col.get(desc[0]), col.get(asc[nd - 1]));
    }
  }
  assert.deepEqual(J.nextSort({ key: 's1W', dir: 'desc' }, 's1W'), { key: 's1W', dir: 'asc' });
  assert.deepEqual(J.nextSort({ key: 's1W', dir: 'asc' }, 'cds'), { key: 'cds', dir: 'desc' });
  assert.deepEqual(J.nextSort({ key: 's1W', dir: 'asc' }, 'name', true), { key: 'name', dir: 'asc' });
  const csv = J.toCsv(DESK.countries, cols).split('\n');
  assert.equal(csv.length, DESK.countries.length + 1);
  assert.ok(csv[0].startsWith('Country,Region,State,1D,1W'));
  assert.ok(csv.some((line) => /,(BOOMING|RISING|MIXED|FALLING|DUMPING),/.test(line)) && csv.some((line) => /,(AAA|AA\+|A\+|BBB),/.test(line)), 'a state and a rating are saved as words');
  assert.ok(J.ratingRank('AAA') > J.ratingRank('BB') && J.ratingRank('nonsense') === null);
});

test('the document it was cut from is whole, and the page\'s own check of it holds', () => {
  assert.equal(DESK.schema, 'global-markets-desk.v1');
  const cov = DESK.coverage;
  assert.ok(cov.with_stocks >= 45 && cov.by_index >= 30 && cov.with_bond >= 40 && cov.with_cds >= 40 && cov.with_leaders >= 40 && cov.with_why >= 40, JSON.stringify(cov));
  assert.equal(cov.with_stocks, DESK.countries.filter((c) => c.stock).length);
  assert.equal(cov.by_index + cov.by_fund + cov.by_companies, cov.with_stocks);
  const chk = J.checkDollars(DESK);
  assert.ok(chk.n > 100 && chk.ok / chk.n > 0.95, JSON.stringify(chk));
  const line = J.statusLine(DESK);
  assert.ok(line.includes(cov.with_stocks + ' stock markets') && line.includes('11 SovCISS (6 more ended)') && line.includes(cov.with_cds + ' sovereign CDS'), line);
  // every market that is rated says why; every booming or dumping market is in the lists; what was behind a move is in words
  for (const c of DESK.countries.filter((x) => x.stock)) {
    assert.ok(c.stock.state_why, c.name);
    assert.equal(DESK.lists.booming.includes(c.iso3), c.stock.state === 'BOOMING');
    assert.equal(DESK.lists.dumping.includes(c.iso3), c.stock.state === 'DUMPING');
    for (const [w, y] of Object.entries(c.why || {})) {
      assert.ok(typeof y.first === 'string' && y.first.length > 10 && Array.isArray(y.drivers), c.name + ' ' + w);
      for (const d of y.drivers) assert.ok(d.label && d.text && d.s >= 0 && d.s <= 1, c.name + ' ' + w + ' ' + d.k);
      if (y.lead) assert.equal(y.drivers[0].k, y.lead);
      assert.ok(J.leadName(y.lead || 'world'));
    }
  }
  // leaders: who lifted a market has a positive contribution, who dragged it a negative one
  for (const c of DESK.countries.filter((x) => x.leaders)) {
    for (const w of Object.keys(c.leaders.lead)) {
      assert.ok(c.leaders.lead[w].up.every((x) => x.c > 0) && c.leaders.lead[w].down.every((x) => x.c < 0), c.name + ' ' + w);
    }
  }
  // a country's own document: series of one length, its basket's weights whole, nothing that should not be published
  const jp = FX.countries.JPN;
  assert.equal(jp.schema, 'global-markets-country.v1');
  assert.ok(jp.stock.d.length === jp.stock.usd.length && jp.stock.usd.length === jp.stock.loc.length && jp.stock.d.length > 300);
  assert.ok(Math.abs(jp.leaders.rows.reduce((a, x) => a + x.w, 0) - 100) < 0.5);
  assert.ok(jp.leaders.rows.every((x, i, a) => !i || a[i - 1].w >= x.w), 'largest first');
  const blob = JSON.stringify(FX).toLowerCase();
  for (const word of ['"isin', '"cusip', '"figi', 'apikey']) assert.ok(!blob.includes(word), word);
  for (const h of jp.headlines) assert.deepEqual(Object.keys(h).sort(), ['d', 'k', 'p', 't', 'u'], 'a headline is its title, its day, its publisher and its link: no article text');
});

test('a phone: a wide table scrolls inside its own box, and the seven sections keep their numbers on every screen', () => {
  // ops 7034, 2026-11-29: with a country's sheet open the page was 508 px wider than a 390 px screen (the companies table,
  // then the two-column blocks); and the section numbers came out 3, 1, 2 on a phone and the menu's own blocks were numbered.
  const page = read('global-markets.html'), js = read('jh-global-markets.js');
  assert.match(js, /function wrapTables\(h\)/);
  assert.match(js, /el\.innerHTML = wrapTables\(h\);/, "the sheet's tables are wrapped");
  assert.match(js, /q\("#gm-method-body"\)\.innerHTML = wrapTables\(h\);/, "the method's tables are wrapped");
  assert.match(page, /\.gm-x\{overflow-x:auto;max-width:100%/);
  assert.match(page, /\.gm-cols>div\{min-width:0\}/, 'a grid column may shrink below its table');
  assert.match(page, /<div class="container" id="gm-host" data-jh-axis="1">/, "the page says which block holds its sections, so the menu's blocks are never numbered");
  const ids = [...page.matchAll(/<section id="([^"]+)">/g)].map((m) => m[1]);
  assert.deepEqual(ids, ['s-glance', 's-map', 's-sheet', 'gm-board', 's-regions', 's-table', 's-method']);
  const reg = JSON.parse(read('config/section-registry.json')).pages['global-markets'];
  // The nightly section crawl appends blocks drawn under the page's own sections (the long view, engine data); the page's seven keep 1 to 7.
  assert.deepEqual(reg.sections.slice(0, ids.length).map((s) => [s.n, s.key]), ids.map((id, i) => [String(i + 1), id]), 'the registry numbers them in reading order');
  assert.deepEqual(reg.sections.slice(ids.length).map((s) => s.n), reg.sections.slice(ids.length).map((s, i) => String(ids.length + i + 1)), 'appended blocks come after the seven, in order');
});

test('against the Bund is worked out from the two yields, never read from a field of that name', () => {
  // 2026-11-29: the sovereign table's spread_vs_bund_bp is not a spread to the Bund (Germany's own reads 19 bp, Brazil's -11 under a
  // 14% yield). The sheet said "-11 bp against the Bund" for Brazil. The page now does the subtraction itself.
  const de = BY.DEU, jp = BY.JPN;
  assert.equal(J.bundSpread(jp, de), Math.round((jp.bond.y10 - de.bond.y10) * 1000) / 10);
  assert.equal(J.bundSpread(de, de), null, 'Germany has no spread to itself');
  assert.equal(J.bundSpread({ iso3: 'XXX', bond: {} }, de), null);
  assert.equal(J.bundSpread(jp, null), null);
  assert.equal(J.fmtSpread(1095.3), '+1,095 bp');
  assert.equal(J.fmtSpread(-277.2), '−277 bp');
  assert.ok(!read('jh-global-markets.js').includes('vs_bund_bp'), 'the page reads no banked spread');
  const eng = read('aws/lambdas/justhodl-global-markets/source/gm_desk.py');
  assert.ok(!eng.includes('row.get("spread_vs_bund_bp")'), 'nor does the engine');
  assert.match(eng, /b\["vs_bund_bp"\] = round\(\(b\["y10"\] - bund\["y10"\]\) \* 100\.0, 1\)/);
});
