'use strict';
// The Borrow cost page (borrow-cost.html + jh-borrow-cost.js) against a document made by the engine's own code:
// tests/fixtures/borrow-desk.json.gz is justhodl-borrow-desk run on its tests' table, with two earlier sessions added to
// the history so the line has something to draw.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const F = require(path.join(R, 'jh-borrow-cost.js'));
const DOC = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'borrow-desk.json.gz'))).toString('utf8'));
const PAGE = fs.readFileSync(path.join(R, 'borrow-cost.html'), 'utf8');
const SRC = fs.readFileSync(path.join(R, 'jh-borrow-cost.js'), 'utf8');

test('a board\'s whole list is the engine\'s own list, in its order, for every board', () => {
  assert.deepEqual(DOC.boards.map((b) => b.key), ['dearest', 'rising', 'falling', 'scarce']);
  for (const b of DOC.boards) {
    const rows = F.rowsOf(DOC, b.key);
    assert.equal(rows.length, b.rows.length, b.key);
    assert.deepEqual(rows.map((r) => r.ticker), b.rows.map((r) => r[0]), b.key);
    assert.deepEqual(rows.map((r) => r.rank), b.rows.map((_, i) => i + 1));
    const html = F.boardHtml(rows, {});
    assert.equal((html.match(/<tr><td>\d+<\/td>/g) || []).length, b.rows.length, 'every row of the board is drawn: no row is held back');
  }
  assert.deepEqual(F.rowsOf(DOC, 'no_such_board'), []);
  const hot = F.rowsOf(DOC, 'dearest')[0];
  assert.deepEqual([hot.ticker, hot.name, hot.class, hot.fee, hot.available, hot.capped, hot.fee_5d], ['HOT', 'Hot Corp', 'stock', 900, 500, 0, 700]);
  assert.equal(DOC.columns.length, DOC.boards[0].rows[0].length);
  for (const h of F.HEADS) assert.ok(DOC.columns.includes(h[0]), h[0] + ' is a column the engine publishes');
});

test('a row reads as a row: the ticker opens the chart, a capped offer says so, a missing figure is a dash', () => {
  const html = F.boardHtml(F.rowsOf(DOC, 'dearest').slice(0, 1), {});
  assert.match(html, /<a class="bc-link" href="\/chart\.html\?s=HOT" data-chart="HOT">HOT<\/a>/);
  assert.match(html, />900%<\/td><td>500<\/td><td>\+150<\/td><td>\+700<\/td><td>−90\.0%<\/td><td>6<\/td>/);
  assert.equal(F.fmtShares(10000000, 1), 'over 10,000,000');
  assert.deepEqual([F.fmtFee(0.25), F.fmtFee(12.5), F.fmtFee(4438.4777), F.fmtFee(null)], ['0.25%', '12.50%', '4,438%', '–']);
  assert.deepEqual([F.fmtPts(3), F.fmtPts(-1.2), F.fmtPts(0), F.fmtPts(undefined)], ['+3.00', '−1.20', '0.00', '–']);
  const bare = F.boardHtml([{ rank: 1, ticker: 'A&B', name: null, class: null, fee: null, available: null, capped: 0, fee_1d: null, fee_5d: null, available_5d_pct: null, days: 1 }], {});
  assert.match(bare, /href="\/chart\.html\?s=A%26B" data-chart="A&amp;B">A&amp;B</);
  assert.equal((bare.match(/–/g) || []).length, 7);
  assert.match(F.boardHtml([], {}), /No ticker to show/);
});

test('sorting turns over, a missing figure sorts last both ways, and the filter reads ticker or name', () => {
  const rows = F.rowsOf(DOC, 'scarce');
  const down = F.sortRows(rows, 'fee', 'desc'), up = F.sortRows(rows, 'fee', 'asc');
  assert.equal(down[0].ticker, 'HOT');
  assert.ok(up[0].fee <= up[1].fee && down[0].fee >= down[1].fee);
  const some = [{ rank: 1, ticker: 'A', fee_5d: null }, { rank: 2, ticker: 'B', fee_5d: 2 }, { rank: 3, ticker: 'C', fee_5d: -1 }, { rank: 4, ticker: 'D' }];
  assert.deepEqual(F.sortRows(some, 'fee_5d', 'desc').map((r) => r.ticker), ['B', 'C', 'A', 'D']);
  assert.deepEqual(F.sortRows(some, 'fee_5d', 'asc').map((r) => r.ticker), ['C', 'B', 'A', 'D']);
  assert.deepEqual(F.sortRows(some, null).map((r) => r.ticker), ['A', 'B', 'C', 'D'], 'no sort is the engine\'s order');
  assert.deepEqual(F.sortRows(F.rowsOf(DOC, 'rising'), 'name', 'asc').map((r) => r.ticker), ['HOT', 'WARM']);
  const all = F.rowsOf(DOC, 'dearest');
  assert.deepEqual(F.filterRows(all, 'hot').map((r) => r.ticker), ['HOT']);
  assert.deepEqual(F.filterRows(F.rowsOf(DOC, 'rising'), 'trust').map((r) => r.ticker), ['WARM'], 'a word of the name finds it');
  assert.equal(F.filterRows(all, '  ').length, all.length);
  assert.ok(F.filterRows(all, 'T11').every((r) => r.ticker.startsWith('T11')) && F.filterRows(all, 'T11').length > 10);
});

test('the glance counts are the engine\'s, and every ticker with a fee is in one band', () => {
  const t = F.tiles(DOC);
  assert.deepEqual(t.map((x) => x[0]), ['Tickers read', 'Median fee', 'Over 10% a year', 'Over 50% a year', 'Over 100% a year', 'Under 10,000 shares on offer']);
  assert.deepEqual([t[0][1], t[1][1], t[2][1], t[4][1]], ['1,206', '12.00%', '603', '151']);
  assert.equal(t[2][2], '50.0% of the names with a fee');
  assert.equal((F.tilesHtml(DOC).match(/class="bc-tile"/g) || []).length, 6);
  const svg = F.bandsSvg(DOC.bands);
  const bars = [...svg.matchAll(/<rect x="130" y="\d+" width="([\d.]+)" height="20" rx="4" fill="#f0b429"><title>([^<]+)<\/title>/g)];
  assert.equal(bars.length, DOC.bands.length);
  assert.equal(DOC.bands.reduce((s, b) => s + b.tickers, 0), DOC.market.with_fee);
  const widest = Math.max(...bars.map((m) => +m[1]));
  assert.equal(widest, 640, 'the fullest band spans the scale');
  assert.match(bars[bars.length - 1][2], /^over 100% a year: 151 tickers, 12\.5%$/);
  assert.equal(F.bandsSvg([]), '');
});

test('the line draws from the second session, one point a session, on the series asked for', () => {
  assert.equal(DOC.history.length, 3);
  const svg = F.historySvg(DOC.history, 'over_100');
  const dots = [...svg.matchAll(/<circle [^>]*><title>([^<]+)<\/title>/g)].map((m) => m[1]);
  assert.deepEqual(dots, ['4 Dec 2026: 140', '7 Dec 2026: 149', '8 Dec 2026: 151']);
  assert.equal((svg.match(/<polyline /g) || []).length, 1, 'one series, one hue');
  assert.match(F.historySvg(DOC.history, 'fee_median'), /8 Dec 2026: 12\.00%/);
  assert.equal(F.historySvg(DOC.history.slice(0, 1), 'over_100'), '');
  assert.equal(F.historySvg([], 'over_100'), '');
  assert.deepEqual(F.SERIES.map((s) => s[0]), ['over_100', 'over_50', 'over_10', 'fee_median']);
  for (const s of F.SERIES) assert.ok(s[0] in DOC.history[DOC.history.length - 1], s[0] + ' is in the engine\'s history rows');
});

test('the words say what is read, on what basis, and that the boards are an excerpt', () => {
  const status = F.statusHtml(DOC);
  assert.match(status, /filed under <b>8 Dec 2026<\/b>/);
  assert.match(status, /The boards show \d{3} of 1,206 tickers: the whole table is kept private/);
  assert.doesNotMatch(status, /more than a day old/);
  assert.match(F.statusHtml(Object.assign({}, DOC, { stale: true })), /more than a day old/);
  assert.match(F.boardNote(DOC, 'rising'), /over five sessions, in points of fee/);
  assert.match(F.boardNote(Object.assign({}, DOC, { change_basis_sessions: 1 }), 'falling'), /over one session/);
  assert.match(F.boardNote(Object.assign({}, DOC, { change_basis_sessions: null, sessions_held: 1 }), 'rising'), /A change needs two sessions and the bank holds 1/);
  assert.match(F.boardNote(DOC, 'scarce'), /among names costing 10% a year or more/);
  assert.equal(F.boardNote(DOC, 'nope'), '');
  const notes = F.notesHtml(DOC);
  assert.match(notes, /Not a market-wide price, an executed rate, or a count of shares sold short/);
  assert.match(notes, /The whole table stays unpublished/);
  assert.match(notes, /No score and no advice/);
  assert.equal(F.esc('<a href="x">&\'</a>'), '&lt;a href=&quot;x&quot;&gt;&amp;&#39;&lt;/a&gt;');
});

test('the page has a place for everything the script draws, numbered, and reads the engine\'s document', () => {
  const ids = [...SRC.matchAll(/\$\("(bc-[a-z-]+)"\)/g)].map((m) => m[1]);
  assert.ok(ids.length >= 9);
  for (const id of new Set(ids)) assert.ok(PAGE.includes('id="' + id + '"'), id + ' is on the page');
  assert.deepEqual([...PAGE.matchAll(/<section id="(s-[a-z]+)" data-jh-sec="(\d)"/g)].map((m) => m[1] + m[2]), ['s-glance1', 's-history2', 's-boards3', 's-method4']);
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-borrow-desk">/);
  assert.match(PAGE, /<script src="\/jh-borrow-cost\.js\?v=\d{8}[a-z]"><\/script>/);
  assert.equal(F.KEY, 'data/borrow-desk.json');
  assert.ok(!/[\w.+-]+\x40[\w-]+\.[\w.-]+/.test(PAGE + SRC), 'no address on the page or in the script');
  for (const href of [...PAGE.matchAll(/<a href="\/([a-z-]+\.html)"/g)].map((m) => m[1])) assert.ok(fs.existsSync(path.join(R, href)), href + ' exists');
});
