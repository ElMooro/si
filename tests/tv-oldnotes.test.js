'use strict';
// jh-tv-oldnotes.js: his old TradingView notes on the matching watchlist rows (Khalid, 2026-12-21: "add the old
// tradingview notes to the corresponding notes in the corresponding tickers in my new watchlist"). Made-up notes only:
// the real ones stay in his private brain store and are read in the browser for the signed-in owner.
const test = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const fs = require('node:fs');
const M = require(path.join(__dirname, '..', 'jh-tv-oldnotes.js'));

const NOTES = [
  { id: 'a1', created: Date.UTC(2023, 0, 5), text: '[TV:DXY] made-up note one' },
  { id: 'a2', created: Date.UTC(2023, 0, 5), text: '[TV:ICEUS:DXY] made-up note one' },
  { id: 'b1', created: Date.UTC(2024, 1, 1), text: '[TV:SPX] made-up note two' },
  { id: 'c1', created: Date.UTC(2024, 2, 1), text: '[TV:UNTAGGED] made-up general note' },
  { id: 'd1', created: Date.UTC(2024, 3, 1), text: '[TV:ZZZQ] made-up note on a ticker never spelled out' },
  { id: 'e1', created: Date.UTC(2024, 4, 1), text: 'a brain note with no TradingView tag' },
  { id: 'f1', created: Date.UTC(2022, 4, 1), text: '[TV:GOLD] made-up gold note' },
  { id: 'f2', created: Date.UTC(2022, 4, 1), text: '[TV:TVC:GOLD] made-up gold note' }
];
const ROWS = ['TVC:DXY', 'CBOE:SPX', 'NASDAQ:ZZZQ', 'NYSE:GOLD', 'TVC:GOLD'];

test('same text on several spellings is one note; untagged and untagged-by-TV notes are left out', () => {
  const g = M.group(NOTES);
  assert.equal(g.length, 4);
  assert.deepEqual(g[0].syms, ['DXY', 'ICEUS:DXY']);
  assert.equal(g[0].d, '2023-01-05');
});

test('matching follows the real instrument through the router, not the spelling', () => {
  global.self = global; // the module's root
  global.jhWatchlistRoute = function (id) { return { 'TVC:DXY': 'DX-Y.NYB', 'ICEUS:DXY': 'DX-Y.NYB', 'TVC:GOLD': 'GC=F' }[id] || ''; };
  delete require.cache[require.resolve(path.join(__dirname, '..', 'jh-tv-oldnotes.js'))];
  const M2 = require(path.join(__dirname, '..', 'jh-tv-oldnotes.js'));
  M2.build(NOTES, ROWS);
  assert.equal(M2.count('TVC:DXY'), 1, 'ICEUS:DXY note lands on TVC:DXY: same dollar index');
  assert.equal(M2.count('NASDAQ:ZZZQ'), 1, 'a bare ticker with one matching row goes to that row');
  assert.equal(M2.count('TVC:GOLD'), 1, 'spot gold note on spot gold');
  assert.equal(M2.count('NYSE:GOLD'), 0, 'never on the miner that shares the ticker');
  assert.equal(M2.count('CBOE:SPX'), 1, 'a bare ticker with exactly one row of that ticker goes there');
  const html = M2.card('TVC:DXY');
  assert.match(html, /From TradingView/);
  assert.match(html, /data-na="tvkeep"/);
  assert.deepEqual(M2.keepText('TVC:DXY', 0), { d: '2023-01-05', text: 'made-up note one' });
  delete global.jhWatchlistRoute;
});

test('the watchlist shows them under its own notes and keeps one as an editable note on request', () => {
  const s = fs.readFileSync(path.join(__dirname, '..', 'jh-tv-watchlist.js'), 'utf8');
  assert.match(s, /\/jh-tv-oldnotes\.js\?v=/);
  assert.match(s, /JHTvOldNotes\.card\(id\)/);
  assert.match(s, /a === "tvkeep"/);
  assert.match(s, /from TradingView/);
});
