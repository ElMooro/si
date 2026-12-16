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
  assert.match(sheet, /<small>Status<\/small><b[^>]*>(Expanding|Slowing|Contracting|Recovering)</);
  assert.match(sheet, /its normal \(100\)/, 'the reading is put in plain words');
  // the status word and the 3-month arrow travel with each reading
  const usa = by.USA, word = { EXPANSION: 'Expanding', AT_RISK: 'Slowing', RECESSION: 'Contracting', RECOVERY: 'Recovering' }[usa.phase];
  assert.equal(phase.text, usa.cli_level.toFixed(1) + ({ rising: '\u2191', falling: '\u2193' }[usa.trend] || ''));
  assert.match(phase.note, new RegExp(word));
  // a one-year change layer appears once the document carries it
  const withYear = JSON.parse(JSON.stringify(F.cycle));
  for (const iso of Object.keys(withYear.by_country)) { withYear.by_country[iso].cli_level_12m_ago = 100; withYear.by_country[iso].cli_change_12m = withYear.by_country[iso].cli_level - 100; }
  const yModel = D.DESKS.cycle.model(withYear, F.recession, F.oecd), yl = yModel.layers.find((l) => l.key === 'year');
  assert.ok(yl, 'the one-year change layer is drawn');
  assert.equal(yl.value('USA', {}).v, withYear.by_country.USA.cli_change_12m);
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


test('the trade and shipping desk: every port and chokepoint as a dot, every country by its cargo, in the engines\' own figures', () => {
  const F = load('world-map-trade.json.gz'), model = D.DESKS.trade.model(F), cols = F.cargo.port_cols;
  const port = (r) => Object.fromEntries(cols.map((k, i) => [k, r[i]]));
  assert.ok(F.counts.ports >= 2000 && F.counts.countries >= 170 && F.counts.chokepoints === 28 && F.counts.chokepoints_placed === 28 && F.unplaced.ports_n === 0);
  assert.deepEqual(model.layers.map((l) => l.key), ['country', 'ports', 'straits', 'calls']);
  assert.deepEqual(D.DESKS.physical.model(F).layers.map((l) => l.key), ['straits', 'country', 'ports', 'calls'], 'the shipping page opens on the chokepoints');
  // every country PortWatch names is one the outlines or the dots can show
  assert.deepEqual(F.cargo.countries.filter((c) => !M.COUNTRIES[c.iso3]).map((c) => c.iso3), []);
  assert.equal(model.countries().length, F.cargo.countries.length);
  for (const mode of ['export', 'import']) {
    const defined = F.cargo.countries.filter((c) => typeof c[mode].pct === 'number');
    const P = M.paint(model, S({ layer: 'country', mode }), WORLD);
    assert.equal(P.coloured, defined.filter((c) => WORLD.paths[c.iso3] || M.DOTS[c.iso3]).length, mode);
    const cn = F.cargo.countries.find((c) => c.iso3 === 'CHN');
    assert.equal(model.layers[0].value('CHN', { mode }).v, cn[mode].pct);
    // a port with cargo in either window is a dot; a zero earlier window leaves it grey, never a made-up percent
    const rows = F.cargo.ports.map(port), now = mode === 'export' ? 'exp_now' : 'imp_now', before = mode === 'export' ? 'exp_before' : 'imp_before', pct = mode === 'export' ? 'exp_pct' : 'imp_pct';
    const dots = model.dots({ layer: 'ports', mode }), want = rows.filter((r) => r[now] > 0 || r[before] > 0);
    assert.equal(dots.length, want.length, mode);
    assert.equal(dots.filter((d) => d.val === null).length, want.filter((r) => typeof r[pct] !== 'number').length);
    assert.ok(dots.every((d) => d.size >= 0 && d.size <= 1 && Math.abs(d.lon) <= 180 && Math.abs(d.lat) <= 90));
    assert.equal(M.paint(model, S({ layer: 'ports', mode }), WORLD).dots, want.length);
    const big = rows.slice().sort((a, b) => b[now] - a[now])[0];
    assert.equal(model.boards({ layer: 'ports', mode })[0].rows[0].dot, big.id, 'the largest port by weight leads its board');
    assert.equal(dots.find((d) => d.id === big.id).size, 1);
  }
  // chokepoints: the PortWatch engine's own seven days against a year ago, and against the 358 days before
  const straits = model.dots({ layer: 'straits', win: 'yoy' }), hormuz = F.calls.chokepoints.find((x) => x.name === 'Strait of Hormuz'), suez = F.calls.chokepoints.find((x) => x.name === 'Suez Canal');
  assert.equal(straits.length, 28);
  assert.ok(straits.every((d) => d.ring && d.label && !/Strait$|Canal$/.test(d.label)));
  assert.equal(straits.find((d) => d.id === hormuz.id).val.v, hormuz.yoy);
  assert.equal(model.dots({ layer: 'straits', win: 'pre' }).find((d) => d.id === suez.id).val.v, suez.vs_preceding);
  assert.equal(model.dotName(hormuz.id), 'Strait of Hormuz');
  const tip = model.dotTip(hormuz.id, { layer: 'straits', win: 'yoy' });
  assert.ok(tip.name === 'Strait of Hormuz' && tip.lines[0][1].includes(M.fmtNum(hormuz.now, 1)) && tip.lines[1][1] === M.fmtPct(hormuz.yoy, 1));
  const sheet = model.dotSheet(hormuz.id, {});
  assert.ok(sheet.includes('A chokepoint') && sheet.includes('The same seven days a year ago') && sheet.includes('The 358 days before') && sheet.includes(M.fmtNum(hormuz.prior_year, 1)));
  const quiet = model.boards({ layer: 'straits', win: 'yoy' })[1];
  const worst = F.calls.chokepoints.filter((x) => typeof x.yoy === 'number').sort((a, b) => a.yoy - b.yoy)[0];
  assert.ok(quiet.title === 'Quieter' && quiet.rows[0].name === worst.name && quiet.rows.every((r) => r.tone < 0));
  // the ports the PortWatch engine follows for vessel calls
  const calls = model.dots({ layer: 'calls', win: 'yoy' });
  assert.equal(calls.length, F.calls.ports.filter((x) => x.lon != null).length);
  assert.ok(calls.length >= 85 && calls.every((d) => d.id.startsWith('c:')));
  // a country's sheet lists every one of its ports; a port's sheet gives both directions
  const cn = model.sheet('CHN', {}), mine = F.cargo.ports.filter((r) => r[2] === 'CHN');
  assert.equal((cn.match(/<tr data-dot=/g) || []).length, mine.length);
  assert.ok(cn.includes('Its ' + mine.length + ' ports, largest first'));
  const one = port(F.cargo.ports[0]), ps = model.dotSheet(one.id, {});
  assert.ok(ps.includes('Exports, last seven days') && ps.includes('Imports, last seven days') && ps.includes(M.esc(M.nameOf(one.iso3))));
  // the boards leave a country with fewer than five ports out of "rising most": one ship is not a trend
  const rising = model.boards({ layer: 'country', mode: 'export' })[0];
  assert.ok(rising.rows.length > 5 && rising.rows.every((r) => { const c = F.cargo.countries.find((x) => x.iso3 === r.iso); return (c.export.ports || c.ports) >= 5 && c.export.pct > 0; }));
  for (let i = 1; i < rising.rows.length; i++) assert.ok(rising.rows[i - 1].v >= rising.rows[i].v);
  // PortWatch's notices are shown as PortWatch words them, newest first, and said to be unvalidated
  const extra = model.extra({});
  assert.ok(extra.includes('unvalidated') && (extra.match(/<tr>/g) || []).length === F.notices.length + 1 && extra.includes('still open'));
  for (let i = 1; i < F.notices.length; i++) assert.ok(F.notices[i - 1].from >= F.notices[i].from);
  assert.match(model.status({}), /research measurements, not a forecast/);
  assert.match(model.layers[0].note, /not customs trade value/);
  assert.match(model.layers[2].note, /not a change in tons/);
  assert.equal(D.DESKS.trade.model(null), null);
  assert.equal(D.DESKS.trade.model({ cargo: { ports: [] }, calls: {} }), null);
  // the two pages: research note, then the map, then the page's own cards; nothing of theirs is changed
  for (const [file, desk, script] of [['port-cargo.html', 'trade', '/jh-cargo-review.js'], ['physical-trade.html', 'physical', '/jh-physical-trade-review.js']]) {
    const html = fs.readFileSync(path.join(ROOT, file), 'utf8');
    const note = html.indexOf('<section class="note"'), host = html.indexOf('<section data-jwm-desk="' + desk + '" data-jh-chrome="1"'), card = html.indexOf('<section class="card"');
    assert.ok(note > 0 && host > note && card > host, file + ': note, then the map, then the page');
    assert.equal(html.split('data-jwm-desk=').length, 2, file);
    assert.ok(html.indexOf('/jh-world-map.js?v=') < html.indexOf('/jh-world-map-desks.js?v='));
    assert.ok(html.includes(script) && !html.includes('innerHTML'));
    assert.deepEqual(D.DESKS[desk].docs, ['data/trade-map.json']);
  }
});

test('on a layer of dots only, no country is coloured or hatched, yet a country with a row still opens its sheet', () => {
  const F = load('world-map-trade.json.gz'), model = D.DESKS.physical.model(F);
  for (const layer of ['straits', 'ports', 'calls']) {
    const P = M.paint(model, S({ layer, mode: 'export', win: 'yoy' }), WORLD);
    assert.equal(P.coloured, 0, layer);
    assert.equal(P.hatched, 0, layer + ': a country whose exports were zero before is not hatched on a layer that says nothing of countries');
    assert.ok(!/url\(#jwm-hatch-[^)]*\)' stroke/.test(P.svg), layer);
    assert.match(P.svg, /<path [^>]*data-iso='CHN' class='jwm-land has'/, layer + ': China can be clicked');
    assert.match(P.svg, /<path [^>]*data-iso='MNG' class='jwm-land'/, layer + ': a country with no port cannot');
  }
  const P = M.paint(D.DESKS.trade.model(F), S({ layer: 'country', mode: 'export' }), WORLD);
  assert.equal(P.hatched, F.cargo.countries.filter((c) => typeof c.export.pct !== 'number').length, 'on the country layer an undefined change is hatched, with its reason');
  assert.match(D.DESKS.trade.model(F).blank('UKR', { mode: 'import' }), /were zero in the 28 days before/);
  assert.equal(D.DESKS.trade.model(F).blank('CHN', { mode: 'export' }), '');
});

test('the World Bank and IMF desk: any indicator on the map, in the provider\'s own figures, with projections said and aggregates apart', () => {
  const F = load('world-map-worlddata.json.gz'), ctx = { places: F.places, year: 2026 };
  const isNum = (v) => typeof v === 'number' && isFinite(v);
  // IMF inflation: projections from the publication year; the newest figure is the newest before them
  const cpi = F.docs['imf:PCPIPCH'], m = D.worldModel(cpi, ctx), P = cpi.periods, base = P.indexOf('2025');
  assert.equal(cpi.projection_from, '2026');
  assert.deepEqual(m.layers.map((l) => l.key), ['level', 'change']);
  const wins = m.layers[0].windows.map((w) => w[0]);
  assert.deepEqual(wins.slice(0, 7), ['latest', '2025', '2024', '2023', '2022', '2021', '2020']);
  assert.deepEqual(m.layers[0].windows.filter((w) => / proj\.$/.test(w[1])).map((w) => w[0]), ['2026', '2027', '2028', '2029', '2030', '2031'], 'every projection year is offered, and marked');
  const known = Object.keys(cpi.rows).filter((c) => M.COUNTRIES[c]);
  assert.equal(m.countries().length, known.length);
  assert.ok(cpi.rows.XKX && cpi.rows.PSE && !cpi.rows.KOS, 'Kosovo and the West Bank and Gaza under the World Bank\'s codes');
  for (const y of ['2025', '2021', '2031']) {
    const i = P.indexOf(y), have = known.filter((c) => isNum(cpi.rows[c][i]));
    assert.equal(M.paint(m, S({ layer: 'level', win: y }), WORLD).coloured, have.length, y);
    assert.equal(m.layers[0].value('USA', { win: y }).text.replace('%', ''), M.fmtNum(cpi.rows.USA[i], 2), y + ': the figure as the IMF prints it, to two places');
  }
  const newest = known.filter((c) => [0, 1, 2, 3, 4, 5].some((k) => isNum(cpi.rows[c][base - k])));
  const PL = M.paint(m, S({ layer: 'level', win: 'latest' }), WORLD);
  assert.equal(PL.coloured, newest.length, 'the newest figure each economy has, no older than six years');
  assert.equal(PL.hatched, known.length - newest.length);
  assert.match(m.layers[0].title({ win: '2031' }), /2031 \(IMF projection\)$/);
  assert.match(m.layers[0].title({ win: 'latest' }), /each economy's newest figure, 2020 to 2025$/);
  assert.match(m.status({}), /from <b>2026<\/b> on, the IMF's projections/);
  // change: percentage points for a percent series, to each economy's own newest figure
  const us = cpi.rows.USA, c5 = m.layers[1].value('USA', { win: '5' });
  assert.ok(Math.abs(c5.v - (us[base] - us[base - 5])) < 1e-9 && / pts$/.test(c5.text) && c5.note === '2020 to 2025');
  assert.equal(m.layers[1].value('USA', { win: '1' }).note, '2024 to 2025');
  // the boards: highest and lowest of the period shown, whole
  const B = m.boards({ layer: 'level', win: '2025' }), top = known.filter((c) => isNum(cpi.rows[c][base])).sort((a, b) => cpi.rows[b][base] - cpi.rows[a][base]);
  assert.equal(B[0].rows[0].iso, top[0]);
  assert.equal(B[1].rows[0].iso, top[top.length - 1]);
  assert.equal(B[0].rows.length, top.length);
  // a country's sheet: newest figure with its rank, the changes, the history as a line with the projections dashed
  const sheet = m.sheet('JPN', {});
  assert.ok(sheet.includes('Newest figure') && sheet.includes('highest of ' + newest.length) && sheet.includes("class='jwd-line'") && sheet.includes('stroke-dasharray') && sheet.includes('Dashed from 2026'));
  assert.equal((sheet.match(/<tr><td/g) || []).length, 14);
  // the IMF's groups are listed apart and never coloured
  const extra = m.extra({});
  assert.ok(extra.includes("The IMF's country groups") && extra.includes('Advanced economies') && extra.includes('never coloured'));
  assert.ok(!m.countries().some((c) => /^G/.test(c) && c.length > 3));
  // dollars: the figures in the IMF's file are in units, whatever scale it displays them at
  const gdp = D.worldModel(F.docs['imf:NGDPD'], ctx), gi = F.docs['imf:NGDPD'].periods.indexOf('2025'), usGdp = F.docs['imf:NGDPD'].rows.USA[gi];
  assert.ok(usGdp > 2e13 && usGdp < 5e13 && F.docs['imf:NGDPD'].scale === 9);
  assert.equal(gdp.layers[0].value('USA', { win: '2025' }).text, '$' + M.fmtNum(usGdp / 1e12, 2) + ' tn');
  assert.equal(gdp.layers[0].scale, 'sqrt', 'a few very large economies do not flatten the rest');
  assert.match(gdp.layers[1].value('USA', { win: '5' }).text, /%$/);
  // a balance is drawn around zero; a World Bank file has no projections and says its own note and source
  const ca = D.worldModel(F.docs['wb:BN.CAB.XOKA.GD.ZS'], ctx);
  assert.equal(ca.layers[0].kind, 'div');
  assert.ok(!ca.layers[0].windows.some((w) => / proj\.$/.test(w[1])));
  assert.ok(ca.layers[0].note.includes('Source:') && !/projection/.test(ca.status({})));
  const res = F.docs['wb:FI.RES.TOTL.CD'], rm = D.worldModel(res, ctx), rb = res.periods.length - 1;
  const cn = [0, 1, 2, 3, 4, 5].map((k) => res.rows.CHN[rb - k]).find(isNum);
  assert.equal(rm.layers[0].value('CHN', { win: 'latest' }).text, '$' + M.fmtNum(cn / 1e12, 2) + ' tn');
  assert.equal(rm.boards({ layer: 'level', win: 'latest' })[0].rows[0].iso, 'CHN', 'China holds the largest reserves');
  // a thin series: what has no figure for the period is hatched with the reason, never coloured
  const debt = D.worldModel(F.docs['wb:GC.DOD.TOTL.GD.ZS'], ctx), dP = M.paint(debt, S({ layer: 'level', win: 'latest' }), WORLD);
  assert.ok(dP.coloured < debt.countries().length && dP.hatched === debt.countries().length - dP.coloured);
  assert.match(debt.blank(debt.countries().find((c) => !debt.layers[0].value(c, { win: 'latest' })), { layer: 'level', win: 'latest' }), /^no figure for \d{4} to \d{4}$/);
  // what cannot be a map
  assert.equal(D.worldModel(null, ctx), null);
  assert.equal(D.worldModel({ periods: ['2024'], rows: {} }, ctx), null);
  assert.equal(D.worldModel({ periods: ['2024'], rows: { ZZZ: [1] }, name: 'x' }, ctx), null, 'no economy the map knows');
  // the file name of an indicator is the engine's
  assert.equal(D.wdKey('wb', 'FP.CPI.TOTL.ZG'), 'data/world-data/wb/FP.CPI.TOTL.ZG.json');
  assert.equal(D.wdKey('wb', 'A B/C'), 'data/world-data/wb/A~20B~2fC.json');
  const build = fs.readFileSync(path.join(ROOT, 'aws/lambdas/justhodl-world-data/source/wd_build.py'), 'utf8');
  assert.ok(build.includes('re.sub(r"[^A-Za-z0-9._-]", lambda m: "~%02x" % ord(m.group()), str(code))'));
  // the page: the map under the title, above the provider cards; its own script untouched
  const html = fs.readFileSync(path.join(ROOT, 'data.html'), 'utf8');
  const h1 = html.indexOf('<h1>DATA</h1>'), host = html.indexOf('<section data-jwm-desk="worlddata" data-jh-chrome="1"'), grid = html.indexOf('id="g"');
  assert.ok(h1 > 0 && host > h1 && grid > host);
  assert.ok(html.includes('/jh-data-feeds.js') && html.includes("fetch('/data/provider-catalog.json") && html.indexOf('/jh-world-map.js?v=') < html.indexOf('/jh-world-map-desks.js?v='));
  assert.deepEqual(D.DESKS.worlddata.docs, ['data/world-data/index.json']);
  assert.equal(typeof D.DESKS.worlddata.start, 'function');
});

test('the three smaller desks: BIS claims, global macro, and the geo page\'s own table, each in its engine\'s own figures and words', () => {
  const F = load('world-map-small.json.gz');
  // BIS: claims on each counterparty; the total is said, never coloured
  const bis = D.bisModel(F.bis, {}), rows = F.bis.by_counterparty.filter((r) => M.iso3Of(r.code));
  assert.equal(rows.length, 18);
  assert.equal(M.iso3Of('5J'), null, 'the BIS code for all countries is not a country');
  assert.deepEqual(bis.layers.map((l) => l.key), ['yoy', 'qoq', 'size']);
  for (const l of ['yoy', 'qoq', 'size']) assert.equal(M.paint(bis, S({ layer: l }), WORLD).coloured, 18, l);
  const jp = F.bis.by_counterparty.find((r) => r.code === 'JP');
  assert.equal(bis.layers[0].value('JPN', {}).v, jp.yoy_pct);
  assert.equal(bis.layers[2].value('JPN', {}).v, jp.latest_bn * 1e9);
  assert.equal(bis.layers[2].value('JPN', {}).text, M.fmtUsd(jp.latest_bn * 1e9));
  assert.match(bis.status({}), /on all countries <b>\$121\.5 tn<\/b>, \+3\.8% on a year/);
  assert.ok(bis.layers[0].note.includes(F.bis.source) && bis.layers[0].note.includes('252'));
  const grow = bis.boards({})[0].rows, top = rows.slice().sort((a, b) => b.yoy_pct - a.yoy_pct)[0];
  assert.equal(grow[0].iso, M.iso3Of(top.code));
  assert.ok(bis.sheet('CYM', {}).includes('Cayman Islands') && bis.sheet('CYM', {}).includes('% of the claims on all countries'));
  assert.equal(D.DESKS.eurodollar.model(F.bis).key, 'eurodollar');
  assert.equal(D.bisModel({ by_counterparty: [] }, {}), null);
  // global macro: the composite around 50, the regime as the engine names it, each component coloured by the engine's own score
  const mac = D.macroModel(F.macro), C = F.macro.countries;
  assert.deepEqual(mac.layers.map((l) => l.key), ['composite', 'regime', 'unemployment', 'pmi', 'ip_yoy', 'equity_3m', 'currency_3m']);
  assert.equal(M.paint(mac, S({ layer: 'composite' }), WORLD).coloured, C.length);
  for (const k of ['unemployment', 'pmi', 'ip_yoy', 'equity_3m', 'currency_3m']) {
    const P = M.paint(mac, S({ layer: k }), WORLD), have = C.filter((c) => c[k]).length;
    assert.equal(P.coloured, have, k);
    assert.equal(P.hatched, C.length - have, k + ': a country without that component is hatched, never coloured');
  }
  const de = C.find((c) => c.code === 'DE'), mx = C.find((c) => c.code === 'MX');
  assert.equal(mac.layers[0].value('DEU', {}).v, de.composite_score - 50);
  assert.equal(mac.layers[1].value('MEX', {}).cat, mx.regime);
  assert.equal(mac.layers[2].value('DEU', {}).v, de.unemployment.score_0_100 - 50, 'coloured by the engine\'s own score');
  assert.equal(mac.layers[2].value('DEU', {}).text, M.fmtNum(de.unemployment.value, 1) + '%');
  assert.equal(mac.layers[5].value('DEU', {}).text, M.fmtPct(de.equity_3m.return_pct, 1));
  assert.ok(mac.sheet('CHN', {}).includes('China (proxy)'), 'the engine\'s own name for the row is kept');
  assert.equal(mac.boards({})[0].rows[0].iso, 'MEX');
  assert.match(mac.blank('CHN', { layer: 'pmi' }), /no pmi component/);
  // the geo page: the table the page itself rendered, under its own column names; counts, never a ranking of risk
  const fmt = (v) => Number(v).toLocaleString('en-US');
  const pg = { head: ['Country', '24h title groups', '48h title groups', 'Raw 48h entries', 'Conflict-term groups', 'Term share', 'First / last included publisher date'],
               rows: F.geo.rankings.map((r) => [r.country, fmt(r.mentions_24h), fmt(r.mentions_48h), fmt(r.raw_mentions_48h), fmt(r.crisis_hits), r.crisis_share == null ? 'Unavailable / legacy' : (100 * r.crisis_share).toFixed(1) + '%', 'a / b']),
               limits: 'News counts do not establish geopolitical severity.', status: '2026-11-29T11:30:31+00:00 · at page load', said: '22 of 22 countries shown. Alphabetical; no risk ranking.' };
  const geo = D.geoModel(pg);
  assert.equal(geo.countries().length, 22, 'every name the engine uses is a country the map knows: N.Korea, S.Korea, Saudi, UK, US');
  assert.deepEqual(geo.layers.map((l) => l.label), ['Title groups', 'Conflict-term groups', 'Term share']);
  assert.deepEqual(geo.layers[0].windows.map((w) => w[1]), ['24h title groups', '48h title groups']);
  const cn = F.geo.rankings.find((r) => r.country === 'China');
  assert.equal(geo.layers[0].value('CHN', { win: '24' }).v, cn.mentions_24h);
  assert.equal(geo.layers[0].value('CHN', { win: '48' }).v, cn.mentions_48h);
  assert.equal(geo.layers[1].value('CHN', {}).v, cn.crisis_hits);
  assert.equal(geo.layers[2].value('CHN', {}).text, (100 * cn.crisis_share).toFixed(1) + '%');
  assert.equal(M.paint(geo, S({ layer: 'share' }), WORLD).coloured, F.geo.rankings.filter((r) => r.crisis_share != null).length);
  assert.equal(geo.boards, undefined, 'no board ranks the countries: the engine publishes no ranking');
  assert.ok(/never a measure of risk/.test(geo.layers[0].note) && geo.layers[0].note.startsWith(pg.limits));
  assert.match(geo.status({}), /WAIT<\/b>: no stress ranking, no forecast/);
  assert.equal(D.DESKS.georisk.goValue('PRK', geo), 'N.Korea', 'the page\'s own picker is set by the page\'s own name');
  assert.equal(D.geoModel({ head: ['Country'], rows: [] }), null);
  // a filtered table is not the whole table: the map waits
  const fake = (count, n) => ({ querySelector: (q) => q === '#geo-countries table' ? { tHead: { rows: [{ cells: pg.head.map((h) => ({ textContent: h })) }] }, tBodies: [{ rows: pg.rows.slice(0, n).map((r) => ({ cells: r.map((c) => ({ textContent: c })) })) }] } : null,
                                   getElementById: (id) => id === 'geo-country-count' ? { textContent: count } : null });
  assert.equal(D.geoPage(fake('3 of 22 countries shown.', 3)), null);
  assert.equal(D.geoPage(fake('22 of 22 countries shown. Alphabetical; no risk ranking.', 22)).rows.length, 22);
  assert.deepEqual(D.DESKS.georisk.docs, [], 'the 8 MB document is not downloaded a second time');
  // the four pages carry the map once, with the same copy of its scripts as every other page
  for (const [file, desk, before] of [['geo-risk.html', 'georisk', '<div class="geo-controls">'], ['bis-crossborder.html', 'bis', '<div class="grid3" id="hero">'], ['eurodollar.html', 'eurodollar', '<section class="panel">'], ['global-macro.html', 'macro', '<div id="globalBanner"']]) {
    const html = fs.readFileSync(path.join(ROOT, file), 'utf8'), host = html.indexOf('<section data-jwm-desk="' + desk + '" data-jh-chrome="1"');
    assert.ok(host > 0 && html.indexOf(before) > host, file + ': the map is above the page\'s own content');
    assert.equal(html.split('data-jwm-desk=').length, 2, file);
    assert.ok(html.indexOf('/jh-world-map.js?v=') > 0 && html.indexOf('/jh-world-map.js?v=') < html.indexOf('/jh-world-map-desks.js?v='));
    assert.ok(D.DESKS[desk]);
  }
  const geoHtml = fs.readFileSync(path.join(ROOT, 'geo-risk.html'), 'utf8');
  assert.ok(geoHtml.indexOf('geo-wait') < geoHtml.indexOf('data-jwm-desk="georisk"') && !geoHtml.includes('innerHTML') && geoHtml.includes('/jh-geo-review.js'));
});
