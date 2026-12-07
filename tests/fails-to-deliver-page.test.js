'use strict';
// Khalid, 2026-12-03: "the fails to deliver should have its own engine and its own tab easily accessible on chart.html".
// The desk is fails-to-deliver.html, drawn by jh-fails-to-deliver.js from what justhodl-fails-to-deliver publishes. The fixture is
// made by the engine itself (its own tests' in-memory bucket run through the handler), so the page is held to the engine's real shapes.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const F = require(path.join(R, 'jh-fails-to-deliver.js'));
const FIX = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'fails-to-deliver.json.gz'))).toString('utf8'));
const PAGE = fs.readFileSync(path.join(R, 'fails-to-deliver.html'), 'utf8');
const SRC = fs.readFileSync(path.join(R, 'jh-fails-to-deliver.js'), 'utf8');
const ROWS = F.rowsOf(FIX.table);

test('a symbol\'s history file is found by the same one-line hash the engine uses', () => {
  assert.deepEqual(['', 'a', 'foobar', 'AAPL', 'GME', 'BRK.B'].map(F.bucketOf), ['c5', '2c', '68', '0b', '5c', '3a']);      // FNV-1a 32, low byte: the engine's test holds the same values
  for (const [bucket, file] of Object.entries(FIX.history)) for (const s of Object.keys(file.symbols)) assert.equal(F.bucketOf(s), bucket, s);
  assert.equal(new Set(Array.from({ length: 4000 }, (_, i) => F.bucketOf('S' + i))).size, 256);
});

test('the whole table reads back as rows, and a board\'s whole list is the engine\'s own list', () => {
  assert.equal(ROWS.length, FIX.desk.table.rows);
  assert.deepEqual(FIX.table.cols, FIX.desk.table.cols);
  const stnd = ROWS.find((r) => r.s === 'STND');
  assert.deepEqual([stnd.sh, stnd.px, stnd.usd, stnd.run, stnd.k], [83000, 10, 830000, 24, 'Stock']);
  assert.ok(!('so' in ROWS.find((r) => r.s === 'FUND')), 'a figure the engine did not give is absent, not zero');
  for (const [key] of F.BOARDS) {
    if (key === F.CLOSED_BOARD) continue;      // 2026-12-07: that board's list comes from the closed borrow table, not from this one (tests/fails-to-deliver-borrow.test.js)
    assert.ok(Array.isArray(FIX.desk.boards[key]), key + ' is a board the engine publishes');
    assert.deepEqual(F.boardRows(key, ROWS, FIX.desk.rules).map((r) => r.s), FIX.desk.boards[key].map((r) => r.s), key);
  }
  assert.equal(Object.keys(FIX.desk.boards).length, F.BOARDS.length - 1, 'no board of the engine is left off the page');
  assert.deepEqual(F.boardRows('nothing', ROWS), []);
});

test('sorting turns over, a missing figure sorts last both ways, and the filter reads symbol or name', () => {
  const up = F.sortRows(ROWS, 'usd', 'asc').map((r) => r.s), down = F.sortRows(ROWS, 'usd', 'desc').map((r) => r.s);
  assert.equal(up[up.length - 1], 'NEWB');
  assert.equal(down[down.length - 1], 'NEWB', 'NEWB has no price: no dollar figure, last either way');
  assert.deepEqual(down.slice(0, 3), ['FUND', 'STND', 'TWIN']);
  assert.deepEqual(F.sortRows(ROWS, 's', 'asc').map((r) => r.s), ['FUND', 'GONE', 'NEWB', 'STND', 'TWIN']);
  assert.deepEqual(F.filterRows(ROWS, 'stn', 'All').map((r) => r.s), ['STND'], 'by the start of the symbol');
  assert.deepEqual(F.filterRows(ROWS, 'big', 'All').map((r) => r.s), ['FUND'], 'by name');
  assert.deepEqual(F.filterRows(ROWS, '', 'Fund').map((r) => r.s), ['FUND']);
  assert.equal(F.filterRows(ROWS, '', 'All').length, ROWS.length);
});

test('the saved file carries every row, dates as dates, and quotes what needs quoting', () => {
  const text = F.csv(ROWS, FIX.desk.dates), lines = text.trim().split('\n');
  assert.equal(lines.length, ROWS.length + 1);
  assert.ok(lines[0].startsWith('symbol,name,class,balance_shares,sec_previous_day_price,dollars,'));
  const stnd = lines.find((l) => l.startsWith('STND,'));
  assert.ok(stnd.includes(',2026-11-03,'), 'the last date on the list and the peak date are written as dates');
  assert.equal(F.csv([{ s: 'A', n: 'Smith, "J" Co' }], []).split('\n')[1].slice(0, 20), 'A,"Smith, ""J"" Co",');
});

test('a symbol\'s series covers every date of the window and never invents a balance', () => {
  const dates = FIX.desk.dates;
  const fund = F.seriesOf(FIX.history[F.bucketOf('FUND')].symbols.FUND, dates), st = F.symbolStats(fund);
  assert.equal(fund.length, dates.length);
  assert.equal(fund.filter((p) => p.sh == null).length, dates.length - 3, 'not reported is no figure, not a zero');
  assert.deepEqual([st.latest, st.latestUsd, st.run, st.days, st.of, st.peak.sh], [500000, 25000000, 3, 3, dates.length, 500000]);
  const gone = F.symbolStats(F.seriesOf(FIX.history[F.bucketOf('GONE')].symbols.GONE, dates));
  assert.deepEqual([gone.latest, gone.run, gone.days, gone.lastOn], [0, 0, 5, dates[dates.length - 2]]);
  const newb = F.seriesOf(FIX.history[F.bucketOf('NEWB')].symbols.NEWB, dates).pop();
  assert.deepEqual([newb.sh, newb.px, newb.usd], [20000, null, null], 'no price in the SEC\'s file: no dollar figure');
  assert.deepEqual(F.seriesOf(null, dates).filter((p) => p.sh != null), []);
});

test('the totals chart stacks dollars by class to the engine\'s own total and draws the other measures as they are', () => {
  const t = FIX.desk.totals, last = t.usd.length - 1;
  const usd = F.stackModel(t, 'usd');
  assert.equal(usd.bars.length, FIX.desk.dates.length);
  assert.ok(Math.abs(usd.bars[last].total - t.usd[last]) < 0.01);
  assert.deepEqual(usd.bars[last].parts.map((p) => p[0]), usd.classes);
  assert.ok(usd.classes.every((c) => F.CLASSES.includes(c) && F.CLASS_INK[c]), 'every class drawn has its own colour and a place in the legend');
  assert.deepEqual(F.CLASSES.map((c) => F.CLASS_INK[c]), ['#3987e5', '#d95926', '#199e70', '#c98500', '#d55181', '#0ca30c'],
    'the six classes wear the checked palette in its fixed order (neighbours in the stack stay apart for colour-blind readers too)');
  assert.deepEqual(Object.keys(t.by_class).filter((c) => !F.CLASSES.includes(c)), [], 'no class of the engine is left undrawn');
  assert.equal(F.stackModel(t, 'securities').bars[last].total, t.securities[last]);
  assert.equal(F.stackModel(t, 'shares').max, Math.max(...t.shares));
  assert.deepEqual([0, 0.7, 1.1, 2.2, 4, 7, 12e6].map(F.niceMax), [1, 1, 2, 2.5, 5, 10, 2e7]);
  const svg = F.barsSvg(usd, FIX.desk.dates, { fmt: F.fmtUsd, label: 'x' });
  assert.ok(svg.startsWith('<svg viewBox="0 0 1000 250"') && svg.includes('class="ftd-hit"') && svg.includes('class="ftd-cross"'));
  assert.ok(!/NaN|undefined|Infinity/.test(svg));
});

test('a date far off the scale of the rest is drawn broken with its value written, and whole one click away', () => {
  // ops 7228, the kept records: 2026-06-29 stands at $435bn against a usual $4bn (GOOG, GOOGL, AMD, XOM for one day)
  const usual = [4, 5, 3, 6, 4.5, 7, 3.5, 5.5, 4.2, 6.1];
  const thirty = [].concat(usual, usual, usual);
  const cases = [thirty, thirty.slice(0, 12).concat([435], thirty.slice(12)), thirty.concat([28]), thirty.concat([28.1]),
    Array(26).fill(1).concat(Array(4).fill(9)), Array(28).fill(0).concat([5, 9]), [1, 2, 400]];
  assert.deepEqual(cases.map(F.offScale), [[], [12], [], [30], [], [], []], 'the engine\'s rule (ftd_build.off_scale), on the same vectors as its own test');
  const values = cases[1].map((v) => v * 1e9), dates = values.map((_, i) => '2026-06-' + String(1 + (i % 28)).padStart(2, '0'));
  const model = { bars: values.map((v) => ({ total: v, parts: [['Fund', v * 0.6], ['Stock', v * 0.4]] })), max: Math.max(...values) };
  const fit = F.barsSvg(model, dates, { fmt: F.fmtUsd, label: 'x' }), full = F.barsSvg(model, dates, { fmt: F.fmtUsd, label: 'x', full: true });
  assert.equal((fit.match(/class="ftd-off"/g) || []).length, 1);
  assert.ok(fit.includes('>$435.00bn ↑</text>'), 'the broken bar carries the value it really stands at');
  assert.equal((fit.match(/class="ftd-cut"/g) || []).length, 2);
  assert.ok(fit.includes('>$10.00bn</text>') && !fit.includes('>$500.00bn</text>'), 'the scale is the scale of every other date');
  assert.ok(full.includes('>$500.00bn</text>') && !full.includes('ftd-off') && !full.includes('ftd-cut'), 'full scale draws it whole, as before');
  const heights = (svg) => [...svg.matchAll(/<rect x="[\d.]+" y="([\d.]+)" width="[\d.]+" height="([\d.]+)" fill="#/g)].map((m) => +m[2]);
  const h = heights(fit), tallest = Math.max(...h);
  assert.ok(Math.abs(h[24] / h[25] - 1.5) < 0.02, 'inside the broken bar the classes keep their proportion (60 to 40)');
  assert.ok(tallest <= 250 - 26 - 24 + 0.5, 'nothing is drawn above the chart');
  assert.ok(!/NaN|undefined|Infinity/.test(fit + full));
  assert.ok(F.barsSvg(F.stackModel(FIX.desk.totals, 'usd'), FIX.desk.dates, { fmt: F.fmtUsd, label: 'x' }).indexOf('ftd-off') < 0, 'an even series has no broken bar');
  assert.deepEqual(FIX.desk.totals.off_scale, { usd: [], shares: [] });
  assert.ok(SRC.includes('data-scale="\' + where + \':fit"') && SRC.includes('Readable scale') && SRC.includes('Full scale'));
  assert.ok(PAGE.includes('id="ftd-scale"') && PAGE.includes('id="ftd-totals-note"') && PAGE.includes('.ftd-seg:empty{display:none}'));
});

test('the six sections carry their numbers in page order', () => {
  const pins = [...PAGE.matchAll(/<section id="(s-[a-z]+)" data-jh-sec="(\d)">/g)].map((m) => [m[1], +m[2]]);
  assert.deepEqual(pins, [['s-symbol', 1], ['s-glance', 2], ['s-totals', 3], ['s-boards', 4], ['s-all', 5], ['s-method', 6]]);
});

test('figures are written the way a desk reads them', () => {
  assert.deepEqual([7171300000, 537800000, 2700, 0, -2500000, null].map(F.fmtUsd), ['$7.17bn', '$537.8m', '$3k', '$0', '−$2.5m', '–']);
  assert.deepEqual([488618480, 8207042, 24, null].map(F.fmtShares), ['488.6m', '8.2m', '24', '–']);
  assert.deepEqual([F.fmtSigned(1000), F.fmtSigned(-9000), F.fmtSigned(0), F.fmtPx(65.53), F.fmtPx(null), F.fmtInt(7583)], ['+1,000', '−9,000', '0', '65.53', '–', '7,583']);
  assert.deepEqual([F.day('2026-11-13'), F.shortDay('2026-11-13'), F.day(null)], ['Nov 13, 2026', 'Nov 13', '–']);
});

test('opened from the chart the desk takes the chart\'s own symbol when it is a plain ticker', () => {
  assert.equal(F.chartSymbol({ top: { jhActive: 'gme' } }), 'GME');
  assert.equal(F.chartSymbol({ top: { jhActive: 'BRK.B' } }), 'BRK.B');
  assert.equal(F.chartSymbol({ top: { jhActive: 'FRED:DGS10' } }), null, 'a macro series is not a ticker');
  assert.equal(F.chartSymbol({ top: { jhActive: 'X:BTCUSD' } }), null);
  const alone = {}; alone.top = alone; alone.jhActive = 'SPY';
  assert.equal(F.chartSymbol(alone), null, 'on its own page the desk has no chart to ask');
  const walled = {}; Object.defineProperty(walled, 'top', { get() { throw new Error('cross-origin'); } });
  assert.equal(F.chartSymbol(walled), null);
});

test('a table shows every column with its sort mark, links each symbol, and cuts only where it says so', () => {
  const html = F.tableHtml(ROWS, { sort: 'usd', dir: 'desc' }, FIX.desk.dates);
  assert.equal((html.match(/<tr>/g) || []).length, ROWS.length + 1);
  assert.equal((html.match(/data-sort="/g) || []).length, F.COLUMNS.length);
  assert.ok(html.includes('data-sort="usd" class="r on"') && html.includes('Dollars ▼'));
  for (const r of ROWS) assert.ok(html.includes('data-sym="' + r.s + '"'), r.s);
  assert.equal((F.tableHtml(ROWS, {}, FIX.desk.dates, 2).match(/<tr>/g) || []).length, 3);
  assert.ok(!F.tableHtml([{ s: '<b>', n: '"x"', k: 'Stock', sh: 1 }], {}, []).includes('<b>'), 'what a file reports is text, never markup');
});

test('the page has a place for every part the script draws, and reads only this engine\'s documents', () => {
  const ids = [...SRC.matchAll(/\$\("(ftd-[a-z-]+)"\)/g)].map((m) => m[1]).filter((id) => !['ftd-q', 'ftd-sym-chartbox', 'ftd-sym-read'].includes(id));
  assert.ok(ids.length >= 14);
  for (const id of new Set(ids)) assert.ok(PAGE.includes('id="' + id + '"'), id + ' is on the page');
  assert.ok(PAGE.includes('id="s-symbol"') && PAGE.includes('id="ftd-sym-go"'));
  assert.ok(PAGE.includes('<script src="/jh-fails-to-deliver.js?v='));
  assert.ok(PAGE.includes('window.JHFailsToDeliver.mount(window)'));
  assert.deepEqual(F.KEYS, { desk: 'data/fails-to-deliver.json', table: 'data/fails-to-deliver/table.json', history: 'data/fails-to-deliver/h/' });
  assert.equal(FIX.desk.table.key, F.KEYS.table);
  assert.equal(FIX.desk.history.prefix, F.KEYS.history);
  assert.ok(SRC.includes('jh-reskin-skip'), 'the data colours are kept out of the site-wide recolouring');
  assert.ok(PAGE.includes('<h1>📭 Fails to deliver</h1>'));
  assert.ok(/not (that day's new fails|a count of short sales)/.test(SRC), 'the page says what a balance is not');
  assert.equal(FIX.desk.notes.length, 6);
  assert.deepEqual(F.CLASSES, FIX.desk.rules.classes, 'the page draws exactly the classes the engine can publish');
});
