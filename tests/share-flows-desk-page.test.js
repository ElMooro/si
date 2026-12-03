'use strict';
// The Share Flows desk page (share-flows-desk.html + jh-share-flows-desk.js) against documents made by the engine's own
// code: tests/fixtures/share-flows-desk.json.gz is justhodl-share-flows-desk run on its tests' bucket, plus a wider set
// of rows put through sf_build's boards, table and headline.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const F = require(path.join(R, 'jh-share-flows-desk.js'));
const FIX = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'share-flows-desk.json.gz'))).toString('utf8'));
const PAGE = fs.readFileSync(path.join(R, 'share-flows-desk.html'), 'utf8');
const SRC = fs.readFileSync(path.join(R, 'jh-share-flows-desk.js'), 'utf8');
const WIDE = F.rowsOf(FIX.wide.table);

test('a board\'s whole list is the engine\'s own list, for every board', () => {
  assert.equal(WIDE.length, 12);
  assert.deepEqual(F.BOARDS.map((b) => b[0]), Object.keys(FIX.wide.boards), 'the page has a tab for every board the engine publishes, in its order');
  for (const [key] of F.BOARDS) {
    assert.deepEqual(F.boardRows(key, WIDE, FIX.desk.rules).map((r) => r.ticker), FIX.wide.boards[key].map((r) => r.ticker), key);
  }
  assert.deepEqual(F.boardRows('top_buybacks', WIDE, FIX.desk.rules).map((r) => r.ticker), ['BIG', 'TWIN', 'MID', 'SELL', 'WASH', 'NOSH']);
  assert.deepEqual(F.boardRows('no_such_board', WIDE, FIX.desk.rules), []);
  const live = F.rowsOf(FIX.table);
  assert.deepEqual(live.map((r) => r.ticker), ['SHRK.B', 'SHRK', 'GROW'], 'the table reads back as rows, the largest market value first');
  assert.equal(FIX.desk.table.rows, live.length);
});

test('the reads are the engine\'s six, in its order, on a scale of two hues either side of a neutral', () => {
  assert.deepEqual(F.READS.map((r) => r[0]), FIX.reads);
  assert.deepEqual(Object.keys(FIX.desk.rules.reads_on_share_count_yoy_pct).sort(), FIX.reads.slice().sort());
  assert.deepEqual(F.READS.map((r) => r[2]), ['#5598e7', '#256abf', '#5c5c57', '#a64545', '#d05555', '#f08a8a'],
    'blue for a shrinking count, red for a growing one, lighter the further from the middle; the name stands beside every mark');
  const bar = F.readsBar(FIX.wide.headline.reads);
  const rects = [...bar.matchAll(/<rect x="([\d.]+)" y="0" width="([\d.]+)"[^>]*fill="(#[0-9a-f]{6})"><title>([^<]+)<\/title>/g)];
  const counted = F.READS.filter((r) => FIX.wide.headline.reads[r[0]]);
  assert.deepEqual(rects.map((m) => m[3]), counted.map((r) => r[2]), 'one segment for each read that has companies');
  const total = counted.reduce((s, r) => s + FIX.wide.headline.reads[r[0]], 0);
  rects.forEach((m, i) => assert.ok(Math.abs((+m[2] + 2) / 1000 - FIX.wide.headline.reads[counted[i][0]] / total) < 0.002, 'its width is its share of the companies'));
  assert.equal(F.readsBar({}), '');
  assert.deepEqual(Object.keys(F.FLAGS), Object.keys(FIX.wide.headline.flags), 'every flag the engine counts has a name and its rule in words');
});

test('sorting turns over, a missing figure sorts last both ways, and the filter reads symbol, name, read or flag', () => {
  const down = F.sortRows(WIDE, 'sh_yoy_pct', 'desc'), up = F.sortRows(WIDE, 'sh_yoy_pct', 'asc');
  assert.equal(down[0].ticker, 'SPIR');
  assert.equal(up[0].ticker, 'TINY');
  assert.equal(down[down.length - 1].ticker, 'NOSH');
  assert.equal(up[up.length - 1].ticker, 'NOSH', 'no share count: last both ways');
  assert.equal(F.sortRows(WIDE, 'insider_net', 'asc')[0].ticker, 'SELL');
  assert.deepEqual(F.sortRows(WIDE, 'ticker', 'asc').slice(0, 2).map((r) => r.ticker), ['BIG', 'CONV']);
  assert.deepEqual(F.filterRows(WIDE, 'wa').map((r) => r.ticker), ['WASH']);
  assert.deepEqual(F.filterRows(WIDE, 'dilu corp').map((r) => r.ticker), ['DILU']);
  assert.deepEqual(F.filterRows(WIDE, '', 'EXTREME_DILUTION').map((r) => r.ticker), ['SPIR']);
  assert.deepEqual(F.filterRows(WIDE, '', 'All', 'SBC_WASH').map((r) => r.ticker), ['WASH']);
  assert.equal(F.filterRows(WIDE, '', 'All', 'All').length, 12);
});

test('figures are written the way a desk reads them, and a count that doubled is a multiple', () => {
  assert.deepEqual([-1.92, 74.19, 99.9, 100, 1900, 235335345.7, null].map(F.fmtCount), ['−1.92%', '+74.2%', '+99.9%', '×2.0', '×20', '×2,353,354', '–']);
  assert.deepEqual([5.1e12, 86.4e9, 1.2e9, 525e6, 30.5e6, 250000, -108e6, 0, null].map(F.fmtUsd), ['$5.10tn', '$86.4bn', '$1.20bn', '$525m', '$30.5m', '$250k', '−$108m', '$0', '–']);
  assert.deepEqual([F.fmtSigned(3.97, 2), F.fmtSigned(-50.65), F.fmtSigned(0), F.fmtPct(1.69, 2), F.fmtPct(null)], ['+3.97%', '−50.6%', '0.0%', '1.69%', '–']);
  assert.equal(F.day('2026-12-02'), 'Dec 2, 2026');
  assert.equal(F.insiderNet({ insider_buy_usd: 3e5, insider_sell_usd: 4e6 }), -3.7e6);
  assert.equal(F.insiderNet({}), null);
});

test('one company\'s cash is drawn line by line against its market value, and a line it does not report says so', () => {
  const shrk = F.rowsOf(FIX.table).find((r) => r.ticker === 'SHRK');
  assert.deepEqual(F.cashModel(shrk).map((x) => x[0]), ['Buyback', 'Dividends', 'Stock sold', 'Stock pay']);
  const svg = F.cashSvg(shrk);
  const bars = [...svg.matchAll(/<rect x="150" y="\d+" width="([\d.]+)" height="18" rx="4" fill="(#[0-9a-f]{6})"/g)];
  assert.deepEqual(bars.map((m) => m[2]), ['#3987e5', '#d95926', '#d95926'], 'buyback in the colour of cash handed back; stock sold and stock pay in the colour of new stock; no bar for dividends');
  assert.equal(+bars[0][1], 430, 'the largest line spans the chart');
  assert.ok(Math.abs(+bars[2][1] / +bars[0][1] - 1.2 / 4.3) < 0.01, 'each bar is its share of the market value');
  assert.ok(svg.includes('>$430m · 4.30% of the market value<') && svg.includes('>not reported<'));
  assert.ok(!/NaN|undefined|Infinity/.test(svg + F.cashSvg({})));
  assert.equal((F.cashSvg({}).match(/<rect/g) || []).length, 0);
});

test('a table shows every column with its sort mark, links each symbol, marks what needs marking, and cuts only where it says so', () => {
  const html = F.tableHtml(WIDE, 5, { sort: 'buyback_ttm_usd', dir: 'desc' });
  assert.equal((html.match(/<th /g) || []).length, F.COLUMNS.length);
  assert.ok(html.includes('data-sort="buyback_ttm_usd" title="Cash paid to buy back stock, last twelve months">Buyback ▼</th>'));
  assert.equal((html.match(/<tr>/g) || []).length, 1 + 5);
  assert.ok(html.includes('<button type="button" class="sfd-link" data-sym="BIG">BIG</button>'));
  assert.ok(html.includes('Buyback heavy</span>') && html.includes('#5598e7'));
  const all = F.tableHtml(WIDE, 0, null);
  assert.equal((all.match(/<tr>/g) || []).length, 1 + 12);
  assert.ok(all.includes('class="sfd-flag" title="SBC wash: A buyback of 1% of the market value or more, of which stock pay'), 'a flag carries its name and rule');
  assert.ok(all.includes('>Mgmt selling</span>') && !all.includes('>Mgmt selling into the buyback</span>'), 'in a table a flag wears its short name, so the row fits the page');
  assert.ok(Object.values(F.FLAGS).every((d) => d.length === 3 && d[2].length <= 16));
  assert.ok(all.includes('×3.4'), 'SPIR, up 240%, reads as a multiple');
  assert.ok(/\+55\.0%<span class="sfd-mark" title="The year-ago count comes from another filing/.test(all), 'a count from two filings is marked');
  assert.ok(!/NaN|undefined/.test(all));
});

test('the saved file carries every row and quotes what needs quoting', () => {
  const text = F.csv(WIDE), lines = text.trim().split('\n');
  assert.equal(lines.length, 1 + 12);
  assert.ok(lines[0].startsWith('ticker,name,read,flags,sh_yoy_pct'));
  assert.ok(lines.some((l) => l.startsWith('WASH,WASH Corp,NEUTRAL,SBC_WASH,0.1,')));
  assert.equal(F.csv([{ ticker: 'X', name: 'A, "B" Co', flags: ['SBC_WASH', 'BUYBACK_BLUFF'] }]).split('\n')[1].slice(0, 44), 'X,"A, ""B"" Co",,SBC_WASH BUYBACK_BLUFF,,,,,');
});

test('opened from the chart the desk takes the chart\'s own symbol when it is a plain ticker', () => {
  const top = { jhActive: 'nvda' };
  assert.equal(F.chartSymbol({ top }), 'NVDA');
  assert.equal(F.chartSymbol({ top: { jhActive: 'calc:dxy' } }), null);
  const self = {}; self.top = self;
  assert.equal(F.chartSymbol(self), null);
  assert.equal(F.chartSymbol(null), null);
});

test('the page has a place for every part the script draws, reads only this engine\'s documents, and keeps the research view a click away', () => {
  const ids = [...SRC.matchAll(/\$\("(sfd-[a-z-]+|s-[a-z]+)"\)/g)].map((m) => m[1]).filter((id) => !['sfd-q'].includes(id));
  assert.ok(ids.length >= 12);
  for (const id of new Set(ids)) assert.ok(PAGE.includes('id="' + id + '"'), id + ' is on the page');
  assert.ok(PAGE.includes('<script src="/jh-share-flows-desk.js?v='));
  assert.ok(PAGE.includes('window.JHShareFlowsDesk.mount(window)'));
  assert.ok(PAGE.includes('<meta name="jh-primary-engine" content="justhodl-share-flows-desk">'));
  assert.deepEqual(F.KEYS, { desk: 'data/share-flows-desk.json', table: 'data/share-flows-desk/table.json' });
  assert.equal(FIX.desk.table.key, F.KEYS.table);
  assert.ok(!/data\/share-flows\.json/.test(SRC + PAGE), 'the recorded research document is the other page\'s; this desk does not read it');
  assert.ok(PAGE.includes('<a href="/share-flows.html">recorded research view</a>') && SRC.includes('href="/share-flows.html"'));
  assert.ok(SRC.includes('jh-reskin-skip'), 'the data colours are kept out of the site-wide recolouring');
  assert.ok(PAGE.includes('<h1>🔬 Share Flows</h1>'), 'his own name for the desk');
  const pins = [...PAGE.matchAll(/<section id="(s-[a-z]+)" data-jh-sec="(\d)">/g)].map((m) => [m[1], +m[2]]);
  assert.deepEqual(pins, [['s-symbol', 1], ['s-glance', 2], ['s-boards', 3], ['s-all', 4], ['s-method', 5]]);
  assert.equal(FIX.desk.notes.length, 8);
  assert.ok([FIX.desk.calls_eligible, FIX.desk.sizing_eligible, FIX.desk.forecast_qualified].every((v) => v === false));
  const old = fs.readFileSync(path.join(R, 'share-flows.html'), 'utf8');
  assert.ok(old.includes('href="/share-flows-desk.html"'), 'the research page points to the desk');
  assert.ok(old.includes('jh-capital-structure-research.js') && old.includes('does not replay protected provider originals'), 'and is otherwise as it was');
});
