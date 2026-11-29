/* The shared world map (jh-world-map.js) and what each desk puts on it (jh-world-map-desks.js).
   Khalid, 2026-11-29: "add it to all these". Fixtures are the engines' own documents, cut by read-only ops 7052 / 7053. */
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path'), zlib = require('node:zlib');
const ROOT = path.join(__dirname, '..');
const M = require('../jh-world-map.js'), D = require('../jh-world-map-desks.js');
const WORLD = JSON.parse(fs.readFileSync(path.join(ROOT, 'assets/cds-world.json'), 'utf8'));
const load = (name) => JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', name))).toString('utf8'));
const KIT = fs.readFileSync(path.join(ROOT, 'jh-world-map.js'), 'utf8'), DESKS = fs.readFileSync(path.join(ROOT, 'jh-world-map-desks.js'), 'utf8');
const S = (o) => Object.assign({ view: 'world', palette: 'rg' }, o);
const coloured = (svg) => (svg.match(/<(path|circle)[^>]*class='jwm-land has[^']*'[^>]*fill='#/g) || []).length;

test('the kit knows every country the outlines draw, by code, by two letters and by the names sources use', () => {
  for (const iso of Object.keys(WORLD.paths)) assert.ok(M.COUNTRIES[iso], iso + ' has a name');
  const two = Object.values(M.COUNTRIES).map((c) => c[1]);
  assert.equal(new Set(two).size, two.length, 'no two-letter code twice');
  assert.ok(Object.keys(M.COUNTRIES).length >= 220);
  for (const iso of Object.keys(M.DOTS)) assert.ok(M.COUNTRIES[iso] && !WORLD.paths[iso] || WORLD.paths[iso], iso);
  const want = { JP: 'JPN', jpn: 'JPN', 'China, Mainland': 'CHN', 'Korea, South': 'KOR', 'N.Korea': 'PRK', 'S.Korea': 'KOR', UK: 'GBR', US: 'USA', Saudi: 'SAU', 'Taiwan Province of China': 'TWN',
    "Côte d'Ivoire": 'CIV', 'The Netherlands': 'NLD', 'Curaçao': 'CUW', 'Macao SAR': 'MAC', 'China (proxy)': 'CHN', 'Russian Federation': 'RUS', 'Türkiye': 'TUR', KY: 'CYM', 'Cayman Islands': 'CYM', 'United Kingdom': 'GBR' };
  for (const [k, v] of Object.entries(want)) assert.equal(M.iso3Of(k), v, k);
  for (const not of ['Total Europe', 'Euro Area', 'All Countries', '5J', '', null, 'Other Asia', 'Grand Total']) assert.equal(M.iso3Of(not), null, String(not));
  assert.match(KIT, /jh-reskin-skip/);
  assert.match(DESKS, /jh-reskin-skip/);
});

test('a layer colours what has a figure, hatches what is named without one, and leaves the rest alone', () => {
  const model = { key: 't', title: 'T', blank: (iso) => (iso === 'IRN' ? 'no print since 2024' : ''),
    layers: [{ key: 'a', label: 'A', kind: 'div', span: 10, value: (iso) => ({ USA: { v: 5, text: '+5' }, BRA: { v: -12, text: '-12' }, CYM: { v: 3, text: '+3' }, DEU: { v: 0, text: '0' } }[iso] || null) },
             { key: 'c', label: 'C', kind: 'cat', cats: [{ k: 'UP', label: 'Up', t: 1 }, { k: 'FLAT', label: 'Flat', t: 0, flat: true }], value: (iso) => (iso === 'JPN' ? { cat: 'UP' } : iso === 'FRA' ? { cat: 'FLAT' } : iso === 'ITA' ? { cat: 'NOPE' } : null) }] };
  const P = M.paint(model, S({ layer: 'a' }), WORLD);
  assert.equal(P.coloured, 4);
  assert.equal(P.hatched, 1);
  assert.equal(coloured(P.svg), 4);
  assert.match(P.svg, /data-iso='IRN' class='jwm-land has' fill='url\(#jwm-hatch-t\)'/);
  assert.match(P.svg, /<circle[^>]*data-iso='CYM'/, 'a place the outlines cannot show is a dot when it has a figure');
  assert.ok(!/<circle[^>]*data-iso='BMU'/.test(P.svg), 'and is not drawn when it has none');
  assert.deepEqual(P.legend.map((l) => l.t), [-1, -0.5, 0, 0.5, 1]);
  assert.equal(M.read(model.layers[0], { v: -12 }, null).t, -1, 'a figure past the span is the full colour, never more');
  assert.equal(M.fill({ t: 1, kind: 'div' }, 'rg'), M.PALETTES.rg.pos);
  assert.equal(M.fill({ t: -1, kind: 'div' }, 'cb'), M.PALETTES.cb.neg);
  assert.equal(M.fill({ t: null }, 'rg'), M.PALETTES.rg.none);
  const C = M.paint(model, S({ layer: 'c' }), WORLD);
  assert.equal(C.coloured, 2, 'a category the layer does not know is not coloured');
  assert.equal(M.fill(M.read(model.layers[1], { cat: 'FLAT' }, null), 'rg'), M.PALETTES.rg.steady);
  const E = M.paint(model, S({ layer: 'a', view: 'europe' }), WORLD);
  assert.match(E.svg, /viewBox='450 27 144 110'/);
});

test('the table of every country sorts both ways on any column, with what has no figure last either way', () => {
  const rows = [{ iso: 'A', name: 'Alpha', region: 'x', cells: { v: 3 } }, { iso: 'B', name: 'Beta', region: 'x', cells: { v: null } }, { iso: 'C', name: 'Gamma', region: 'y', cells: { v: -7 } }, { iso: 'D', name: 'Delta', region: 'y', cells: { v: 11 } }];
  assert.deepEqual(M.sortRows(rows, 'v', 'desc').map((r) => r.iso), ['D', 'A', 'C', 'B']);
  assert.deepEqual(M.sortRows(rows, 'v', 'asc').map((r) => r.iso), ['C', 'A', 'D', 'B']);
  assert.deepEqual(M.sortRows(rows, 'name', 'asc').map((r) => r.iso), ['A', 'B', 'D', 'C']);
  assert.equal(M.fmtUsd(1.234e12), '$1.23 tn');
  assert.equal(M.fmtUsd(-3.4e9, true), '−$3.4 bn');
  assert.equal(M.fmtPct(2.345), '+2.3%');
  assert.equal(M.monthOf('2026-09-01'), 'Sep 2026');
  assert.match(KIT, /data-jh-chrome/, "the page's own sections keep their numbers");
});

/* ------------------------------------------------------------------------------------------------ 1. cycle and recession */
test('the cycle desks: the model\'s 34 economies by its own labels, and the recession engine\'s abstention is kept', () => {
  const F = load('world-map-cycle.json.gz'), model = D.DESKS.cycle.model(F.cycle, F.recession, F.oecd), by = F.cycle.by_country;
  assert.equal(model.countries().length, 34);
  assert.deepEqual(model.layers.map((l) => l.key), ['phase', 'level', 'change', 'pillar', 'oecd', 'agree', 'legacy']);
  const P = M.paint(model, S({ layer: 'phase' }), WORLD);
  assert.equal(P.coloured, 34);
  const counts = {};
  for (const iso of model.countries()) counts[by[iso].phase] = (counts[by[iso].phase] || 0) + 1;
  for (const p of D.PHASES) assert.match(model.status({}), new RegExp('<b>' + (counts[p.k] || 0) + '</b> ' + p.label.toLowerCase()));
  assert.equal(model.boards({}).reduce((n, b) => n + b.rows.length, 0), 34, 'the four boards hold every economy once');
  assert.match(model.layers[0].note, /not an official determination/);
  // every figure is the document's own
  const phase = model.layers[0].value('USA', {}), lvl = model.layers[1].value('USA', {}), chg = model.layers[2];
  assert.equal(phase.cat, by.USA.phase);
  assert.equal(lvl.v, by.USA.cli_level - 100);
  assert.equal(chg.value('USA', { win: '6M' }).v, by.USA.six_month_change);
  assert.equal(chg.value('USA', { win: '1M' }).v, by.USA.mom_change);
  assert.equal(chg.value('USA', { win: '1Y' }).v, by.USA.yoy_change);
  for (const [p] of D.PILLARS) assert.equal(model.layers[3].value('USA', { win: p }).v, by.USA.composite.pillars[p].z);
  assert.equal(M.paint(model, S({ layer: 'oecd' }), WORLD).coloured, Object.entries(F.oecd.by_country).filter(([iso, r]) => M.COUNTRIES[iso] && !r.aggregate && typeof r.cli === 'number').length);
  assert.equal(M.paint(model, S({ layer: 'oecd' }), WORLD).coloured, 17, 'the OECD groups (G7, G20, the four large European economies) are not countries and are not drawn');
  // the recession engine abstains: its qualified rows carry no probability, and the map reads none from them
  assert.ok(F.recession.countries.every((r) => r.recession_prob_pct === null));
  assert.equal(F.recession.decision.verb, 'WAIT');
  const legacy = model.layers.find((l) => l.key === 'legacy');
  assert.match(legacy.title, /not a probability/);
  assert.match(legacy.note, /publishes no qualified recession probability/);
  assert.equal(legacy.value('USA', {}).v, F.recession.unqualified_legacy_calculation.countries.find((r) => r.iso3 === 'USA').recession_prob_pct);
  const noLegacy = JSON.parse(JSON.stringify(F.recession));
  delete noLegacy.unqualified_legacy_calculation;
  assert.ok(!D.DESKS.cycle.model(F.cycle, noLegacy, F.oecd).layers.some((l) => l.key === 'legacy'), 'no legacy numbers, no legacy layer');
  assert.deepEqual(D.DESKS.cycle.model(F.cycle, null, null).layers.map((l) => l.key), ['phase', 'level', 'change', 'pillar', 'oecd'], 'the map still draws from the cycle document alone');
  assert.equal(D.DESKS.cycle.model(null, F.recession, F.oecd), null);
  // a sheet and a table
  const sheet = model.sheet('USA', {});
  assert.match(sheet, /Model classification/);
  assert.match(sheet, /data-jwm-go='USA'/);
  assert.match(sheet, /diagnostic output, not a probability/);
  const T = M.tableRows(model, S({ layer: 'phase' }));
  assert.equal(T.rows.length, 34);
  assert.ok(T.cols.length >= 15);
  assert.equal(M.csvOf(model, S({ layer: 'phase' })).split('\n').length, 35);
});

test('the two cycle pages carry the map after their research note, and nothing of theirs is changed', () => {
  for (const [file, desk, script] of [['global-cycle.html', 'cycle', 'jh-business-cycle-review.js'], ['global-recession.html', 'recession', 'jh-recession-review.js']]) {
    const html = fs.readFileSync(path.join(ROOT, file), 'utf8');
    const note = html.indexOf('<section class="note"'), host = html.indexOf('<section data-jwm-desk="' + desk + '" data-jh-chrome="1"'), stats = html.indexOf('<div class="stats">');
    assert.ok(note > 0 && host > note && stats > host, file + ': note, then the map, then the page');
    assert.ok(html.indexOf('/jh-world-map.js?v=') < html.indexOf('/jh-world-map-desks.js?v='), 'the kit loads before the desks');
    assert.ok(html.includes(script) && html.includes('WAIT') && !html.includes('innerHTML'));
    assert.ok(D.DESKS[desk] && D.DESKS[desk].docs.includes('data/global-business-cycle.json'));
  }
});

/* ------------------------------------------------------------------------------------------------ 2. the money-flow engine */
test('the money-flow desk: the engine\'s 41 single-country rows and its United States segment, in its own windows', () => {
  const F = load('world-map-flows.json.gz'), model = D.DESKS.flows.model(F);
  assert.equal(model.unknown.length, 0, 'every country the engine names is one the map knows: ' + model.unknown);
  assert.equal(model.countries().length, F.groups.countries.length + 1);
  const wins = F.windows.map((w) => w.key);
  assert.deepEqual(model.layers[0].windows.map((w) => w[0]), wins);
  const india = F.groups.countries.find((r) => r.id === 'India'), us = F.groups.segments.find((r) => /United States/.test(r.id));
  for (const w of wins) {
    assert.equal(model.layers[0].value('IND', { win: w }).v, india.w[w].pct);
    assert.equal(model.layers[1].value('IND', { win: w }).v, india.w[w].net);
    assert.equal(model.layers[1].value('USA', { win: w }).v, us.w[w].net, 'the United States is the engine\'s own segment');
    const P = M.paint(model, S({ layer: 'pct', win: w }), WORLD);
    assert.equal(P.coloured, model.countries().filter((iso) => model.layers[0].value(iso, { win: w })).length);
  }
  assert.equal(M.paint(model, S({ layer: 'pct', win: 'm1' }), WORLD).coloured, 42);
  // dollars are on a root scale: a quarter of the span is half the colour, and the legend says so
  const usd = model.layers[1], span = usd.span.m1;
  assert.equal(M.read(usd, { v: span / 4 }, 'm1').t, 0.5);
  assert.equal(M.read(usd, { v: -span * 9 }, 'm1').t, -1);
  assert.deepEqual(M.legendOf(usd, 'm1').map((l) => l.label.replace(/\u2212/g, '-')), ['-$2.0 bn or less', '-$500 m', '$0', '+$500 m', '+$2.0 bn or more']);
  // the boards split the countries with a flow into in and out, each once
  const net = (iso) => (iso === 'USA' ? us : F.groups.countries.find((r) => M.iso3Of(r.id) === iso)).w.m1.net;
  const B = model.boards({ win: 'm1' }), moved = model.countries().filter((iso) => net(iso) !== 0).length;
  assert.equal(B[0].rows.length + B[1].rows.length, moved);
  assert.equal(B[2].rows.length, moved);
  assert.ok(B[0].rows.every((r) => r.tone > 0) && B[1].rows.every((r) => r.tone < 0));
  assert.match(model.status({ win: 'm1' }), /<b>42<\/b> countries/);
  const sheet = model.sheet('IND', { win: 'm1' });
  assert.match(sheet, /the engine(&#39;|')s row/);
  assert.ok(sheet.includes('India'));
  assert.match(sheet, /data-jwm-row='countries\|India'/);
  assert.equal((sheet.match(/<tr/g) || []).length, wins.length + 1);
  assert.match(model.sheet('USA', { win: 'm1' }), /data-jwm-row='segments\|Equity/);
  assert.equal(D.DESKS.flows.model({ groups: { countries: [] } }), null);
  assert.equal(M.tableRows(model, S({ layer: 'pct', win: 'm1' })).cols.length, 2 + 2 * wins.length);
  const html = fs.readFileSync(path.join(ROOT, 'global-flow-desk.html'), 'utf8');
  assert.ok(html.indexOf('data-jwm-desk="flows"') > 0 && html.indexOf('data-jwm-desk="flows"') < html.indexOf('<div id="mm-root">'), 'the map is above the money map');
  assert.ok(html.indexOf('/jh-money-map.js') < html.indexOf('/jh-world-map.js') && html.includes('<main id="research-view" hidden>'), 'the money map and the research view are as they were');
  // a research link (?run=, #research) keeps the page to itself: the map steps aside while the research view shows
  assert.equal(D.DESKS.flows.hideWhen({ getElementById: () => ({ hidden: false }) }), true);
  assert.equal(D.DESKS.flows.hideWhen({ getElementById: () => ({ hidden: true }) }), false);
});

/* ------------------------------------------------------------------------------------------------ 3. capital inflows */
test('the capital-inflows desk: the Treasury\'s own by-country series, by security and period, in dollars', () => {
  const F = load('world-map-capital.json.gz'), model = D.DESKS.capital.model(F), U = 1e6;
  const cur = F.countries.filter((c) => !c.late);
  assert.equal(model.countries().length, cur.length);
  assert.ok(cur.length >= 75 && F.checks.grand_total_matches_research === true && F.unmapped.length === 0);
  assert.deepEqual(model.layers.map((l) => l.key), ['buy', 'hold', 'holdchg', 'us']);
  const jp = F.countries.find((c) => c.iso3 === 'JPN'), buy = model.layers[0], hold = model.layers[1], chg = model.layers[2], us = model.layers[3];
  for (const [mode] of buy.modes) for (const [win] of buy.windows) {
    const want = jp.flows[mode] && jp.flows[mode][win], got = buy.value('JPN', { mode, win });
    if (typeof want === 'number') assert.equal(got.v, want * U, mode + ' ' + win + ': the Treasury states millions, the map shows dollars'); else assert.equal(got, null);
    const n = cur.filter((c) => c.flows[mode] && typeof c.flows[mode][win] === 'number').length;
    assert.equal(M.paint(model, S({ layer: 'buy', mode, win }), WORLD).coloured, n, mode + ' ' + win);
  }
  for (const [mode] of hold.modes) {
    const h = jp.holdings[mode];
    assert.equal(hold.value('JPN', { mode }).v, h.last * U);
    assert.equal(chg.value('JPN', { mode }).v, h.pct12);
    assert.equal(M.paint(model, S({ layer: 'hold', mode }), WORLD).coloured, cur.filter((c) => c.holdings[mode] && typeof c.holdings[mode].last === 'number').length);
  }
  assert.equal(us.value('JPN', { mode: 'us_total', win: 'm12' }).v, jp.flows.us_total.m12 * U);
  // a financial centre the outlines cannot show is a dot, with its figure: it can be the largest buyer on the map
  const P = M.paint(model, S({ layer: 'buy', mode: 'total', win: 'm12' }), WORLD);
  assert.match(P.svg, /<circle[^>]*data-iso='CYM'/);
  assert.match(P.svg, /<text[^>]*data-iso='CYM'/);
  const B = model.boards({ layer: 'buy', mode: 'total', win: 'm12' });
  const top = cur.filter((c) => c.flows.total && typeof c.flows.total.m12 === 'number').sort((a, b) => b.flows.total.m12 - a.flows.total.m12);
  assert.equal(B[0].rows[0].iso, top[0].iso3);
  assert.equal(B[1].rows[0].iso, top[top.length - 1].iso3);
  assert.equal(B[0].rows.length + B[1].rows.length, top.filter((c) => c.flows.total.m12 !== 0).length);
  assert.equal(model.boards({ layer: 'hold', mode: 'all_treas' })[0].rows[0].iso, 'JPN', 'Japan holds the most Treasuries');
  // the Treasury's totals and groups are shown apart and never coloured or added
  const extra = model.extra({ layer: 'buy', mode: 'total', win: 'm12' });
  assert.ok(extra.includes('Total Europe') && extra.includes('Grand Total') && extra.includes('never added to the countries'));
  assert.ok(!model.countries().some((iso) => !M.COUNTRIES[iso]));
  assert.match(model.status({ layer: 'buy', mode: 'total', win: 'm12' }), /the grand total agrees with your research engine/);
  assert.match(model.layers[0].note, /legally resident/);
  const sheet = model.sheet('JPN', {});
  assert.ok(sheet.includes('Japan') && sheet.includes('code 42609') && (sheet.match(/<svg/g) || []).length === 2 && sheet.includes("data-jwm-scroll='cards'"));
  assert.equal(D.DESKS.capital.model(null), null);
  assert.equal(D.DESKS.capital.model({ countries: [] }), null);
  const html = fs.readFileSync(path.join(ROOT, 'capital-inflows.html'), 'utf8');
  const head = html.indexOf('</header>'), host = html.indexOf('data-jwm-desk="capital" data-jh-chrome="1"'), sheetAt = html.indexOf('id="jh-tearsheet"'), cards = html.indexOf('id="cards"');
  assert.ok(head > 0 && host > head && sheetAt > host && cards > sheetAt, 'the heading, then the map, then his tearsheet and the page');
  assert.ok(html.includes('/jh-tic-page.js') && html.includes('/jh-tearsheet.js'));
});

