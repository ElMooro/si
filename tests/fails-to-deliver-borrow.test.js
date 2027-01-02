'use strict';
// The owner, 2026-12-07, of the borrow bank and the Taiwan bank: "Now add them to the corresponding engines".
// The Fails to deliver desk (engine 1.4.0) reads the borrow bank's closed table and puts, beside each row ON ITS BOARDS, what the
// borrow costs and how many shares are on offer, and adds one board: failing balances that are dear to borrow. The table of every
// symbol has no borrow column - the bank's table is not published. The fixture is made by the engine's own tests' world.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const F = require(path.join(R, 'jh-fails-to-deliver.js'));
const FIX = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'fails-to-deliver-borrow.json.gz'))).toString('utf8'));
const OLD = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'fails-to-deliver.json.gz'))).toString('utf8'));
const SRC = fs.readFileSync(path.join(R, 'jh-fails-to-deliver.js'), 'utf8');
const D = FIX.desk, ROWS = F.rowsOf(FIX.table);

test('the engine publishes the reading on its boards and a board of failing balances that are dear to borrow', () => {
  assert.equal(D.version, '1.4.0');
  assert.equal(D.borrow.ok, true);
  assert.equal(D.borrow.bank, 'justhodl-borrow-bank');
  assert.match(D.borrow.rule, /indicative/);
  assert.match(D.borrow.rule, /these boards only/);
  assert.deepEqual(D.boards.dear_to_borrow.map((r) => r.s), ['STND']);
  const stnd = D.boards.largest_usd.find((r) => r.s === 'STND'), fund = D.boards.largest_usd.find((r) => r.s === 'FUND'), twin = D.boards.largest_usd.find((r) => r.s === 'TWIN');
  assert.deepEqual([stnd.bf, stnd.ba, stnd.bf5], [42.5, 1500, 12]);
  assert.deepEqual([fund.bf, fund.bc], [0.25, 1]);
  assert.ok(!('bf' in twin), 'a symbol the broker does not list carries no figure');
  assert.equal(Object.keys(D.boards).length, F.BOARDS.length, 'every board of the engine is on the page, the new one too');
  assert.ok(F.BOARDS.some((b) => b[0] === F.CLOSED_BOARD && /dear to borrow/i.test(b[1]) && /not a quote/.test(b[2])));
});

test('the table of every symbol has no borrow column, and a symbol on no board has no figure anywhere', () => {
  assert.ok(!FIX.table.cols.some((c) => ['bf', 'ba', 'bc', 'bf5'].includes(c)));
  assert.ok(!JSON.stringify(D.boards).includes('"NEWB"'), 'NEWB fails 10,000 shares and has a fee in the bank, but stands on no board');
  assert.ok(!JSON.stringify(FIX).includes('"ELSE"') || !JSON.stringify(D.boards).includes('"ELSE"'));
  assert.equal(D.borrow.with_a_reading, 3);
  assert.equal(D.borrow.tickers_shown, 2);
});

test('a board opened whole from the table keeps the reading of the rows the document gave one, and nothing for the rest', () => {
  const whole = F.withBorrow(F.boardRows('largest_usd', ROWS, D.rules), D.boards);
  assert.deepEqual(whole.map((r) => [r.s, r.bf === undefined ? null : r.bf]), [['FUND', 0.25], ['STND', 42.5], ['TWIN', null]]);
  assert.ok(!('bf' in ROWS.find((r) => r.s === 'STND')), 'the table\'s own rows are not changed');
  assert.deepEqual(F.withBorrow(ROWS, {}), ROWS);
  assert.deepEqual(F.withBorrow(ROWS, null), ROWS);
});

test('the two columns: a fee in percent a year, bold from 10%, its five-session change on hover; shares on offer, "over 10m" where the file stops counting', () => {
  const [fee, avail] = F.BORROW_COLUMNS;
  assert.deepEqual([fee[0], fee[1], avail[0], avail[1]], ['bf', 'Borrow fee', 'ba', 'To borrow']);
  assert.match(fee[3], /indicative/);
  const stnd = D.boards.largest_usd.find((r) => r.s === 'STND'), fund = D.boards.largest_usd.find((r) => r.s === 'FUND');
  assert.equal(F.cellHtml(stnd, fee), '<span title="+12.00 points over five sessions" style="font-weight:700">42.5%</span>');
  assert.equal(F.cellHtml(fund, fee), '<span>0.25%</span>');
  assert.equal(F.cellHtml({ bf: 9.994 }, fee), '<span>9.99%</span>');
  assert.equal(F.cellHtml({ bf: 104.3335 }, fee), '<span style="font-weight:700">104%</span>');
  assert.equal(F.cellHtml({ bf: 4438.4777 }, fee), '<span style="font-weight:700">4,438%</span>', 'the broker lists four-figure fees for a few names: written whole, with its thousands mark');
  assert.equal(F.cellHtml({}, fee), '–');
  assert.equal(F.cellHtml(stnd, avail), '1,500');
  assert.equal(F.cellHtml(fund, avail), 'over 10m');
  assert.equal(F.cellHtml({}, avail), '–');
  const cols = F.boardColumns().map((c) => c[0]);
  assert.deepEqual(cols.slice(cols.indexOf('usd'), cols.indexOf('usd') + 3), ['usd', 'bf', 'ba'], 'right after Dollars: the size of the fail, then what it costs to borrow');
  assert.deepEqual(cols.filter((c) => c !== 'bf' && c !== 'ba'), F.COLUMNS.map((c) => c[0]), 'every other column where it was');
  const html = F.tableHtml(D.boards.largest_usd, {}, D.dates, 15, F.boardColumns());
  assert.equal((html.match(/<th /g) || []).length, F.COLUMNS.length + 2);
  assert.ok(html.startsWith('<table class="ftd-table ftd-wide">') && F.tableHtml(D.boards.largest_usd, {}, D.dates, 15).startsWith('<table class="ftd-table">'), 'the wider table is marked so the page can tighten it');
  const PAGE = fs.readFileSync(path.join(R, 'fails-to-deliver.html'), 'utf8');
  assert.ok(PAGE.includes('table.ftd-table.ftd-wide td:nth-child(2){max-width:170px}') && PAGE.includes('#ftd-glance{grid-template-columns:repeat(auto-fit,minmax(150px,1fr))}'));
  assert.equal((F.tableHtml(D.boards.largest_usd, {}, D.dates, 15).match(/<th /g) || []).length, F.COLUMNS.length, 'without the reading the table is as it was');
});

test('the note under the board and the tile say what was read and when; a desk without the reading shows neither', () => {
  const line = F.borrowLine(D.borrow);
  assert.match(line, /^Read Dec 4, 2026: 1 of the 3 balances of 10,000 shares or more that the broker lists cost 10% a year or more/);
  assert.match(line, /the middle one costs 8\.00%/);
  assert.deepEqual(F.borrowTile(D.borrow).slice(0, 2), ['Dear to borrow', '1']);
  assert.equal(F.borrowLine({ ok: false, why: 'the table is weeks old' }), '');
  assert.equal(F.borrowTile({ ok: false }), null);
  assert.equal(F.borrowTile(undefined), null);
  assert.equal(OLD.desk.borrow, undefined, 'the older document has no borrow block');
  assert.ok(SRC.includes('if (closed && !borrowOn())'), 'the board is not offered when the desk carries no reading');
  assert.ok(SRC.includes('b[0] !== CLOSED_BOARD || borrowOn()'));
});

test('a saved file carries the two figures when the rows have them, and is as before when they have not', () => {
  const withIt = F.csv(D.boards.largest_usd, D.dates).split('\n');
  assert.ok(withIt[0].endsWith(',borrow_fee_pct_a_year,shares_on_offer_to_borrow'));
  assert.ok(withIt.find((l) => l.startsWith('STND,')).endsWith(',42.5,1500'));
  const without = F.csv(F.rowsOf(OLD.table), OLD.desk.dates).split('\n');
  assert.ok(without[0].endsWith(',days_of_volume'));
});
