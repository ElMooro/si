'use strict';
// Filing word trends page (jh-filing-words.js on filing-words.html), from justhodl-filing-words (SEC EDGAR full-text search).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const K = require(path.join(R, 'jh-filing-words.js'));
const PAGE = fs.readFileSync(path.join(R, 'filing-words.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const months = [];
for (let y = 2001; y <= 2026; y++) for (let m = 1; m <= 12; m++) { if (y === 2026 && m > 11) break; months.push(y + '-' + String(m).padStart(2, '0')); }
const S = (f) => months.map((_, i) => f(i));
const T = { early: { on: 20, on_fall: 40, off: 100, off_fall: 20, on_ret: -3, off_ret: 8 }, late: { on: 15, on_fall: 30, off: 150, off_fall: 10, on_ret: 2, off_ret: 12 }, verdict: 'warning held up in both periods' };
const DOC = {
  through: '2026-11', months, base: S(() => 5000), spx: S((i) => 1000 * Math.pow(1.006, i)), groups: ['Worry about the economy', 'Growth and themes'],
  series: { recession: S((i) => 10 + (i % 24)), ai: S((i) => i / 10) },
  rows: [{ id: 'recession', name: 'Recession', group: 'Worry about the economy', kind: 'warn', now: 21.5, yoy: 40, rank: 88, rising: true, test: T, who_month: '2026-11', sectors: [['Technology', 50], ['Real estate and finance', 20]], companies: [['Nvidia Corp', 'NVDA', 9], ['Psi <b>Corp</b>', null, 3]] },
    { id: 'ai', name: 'Artificial intelligence', group: 'Growth and themes', kind: 'watch', now: 31, yoy: 12, rank: 100, rising: false, test: { early: {}, late: {}, verdict: 'no edge' }, sectors: [], companies: [] }],
  read: 'x', generated_at: '2027-01-01T12:05:00+00:00',
};

test('table by group, picked words colored, verdicts shown', () => {
  const h = K.tableHtml(DOC, ['ai']);
  assert.equal((h.match(/data-fw=/g) || []).length, 2); assert.match(h, /class='grp'/); assert.match(h, /warning held up/); assert.match(h, /tr class='pick on' data-fw='ai'/);
  assert.match(h, /\+40%/);
});

test('chart draws each picked word and the S&P 500, key and tiles', () => {
  const c = K.chartSvg(DOC, ['recession', 'ai'], 900);
  assert.match(c, /data-fw-line='recession'/); assert.match(c, /data-fw-line='ai'/); assert.match(c, /data-fw-line='spx'/); assert.ok(!/NaN/.test(c));
  assert.match(K.chartSvg(DOC, [], 900), /Press up to three/);
  const t = K.tiles(DOC); assert.match(t, /1 of 1/); assert.match(t, /Recession/);
});

test('who uses it escapes names and links tickers to the symbol page; search goes to the SEC as a phrase', () => {
  const w = K.whoHtml(DOC, 'recession');
  assert.ok(!w.includes('<b>Corp')); assert.match(w, /symbol.html\?s=NVDA/); assert.match(w, /Nov 2026/);
  assert.match(K.testHtml(DOC), /40% \/ 20%/);
  assert.equal(K.secPage('price increases'), 'https://www.sec.gov/edgar/search/#/q=%22price%20increases%22&forms=10-K%252C10-Q%252C8-K');
  assert.equal(K.secPage(' '), null);
});

test('earnings calls table: shares, change and who said it, linked', () => {
  const d = Object.assign({}, DOC, { calls: { quarters: ['2025Q3', '2025Q4'], n: [480, 490], through: '2025Q4', left: 12, rows: { recession: { now: 20, yago: 10, chg: 10, series: [10, 20], top: [['NVDA', 4], ['A<b>', 2]] } } } });
  const h = K.callsHtml(d);
  assert.match(h, /490 S&amp;P 500 calls read for 2025 Q4/); assert.match(h, /12 older calls/); assert.match(h, /symbol.html\?s=NVDA/); assert.ok(!h.includes('A<b>')); assert.match(h, /class='dn'>\+10.0/);
  assert.match(K.callsHtml(DOC), /still being read/);
});

test('page, engine tag, credit and GO codes', () => {
  assert.ok(PAGE.includes('justhodl-filing-words') && PAGE.includes('/jh-filing-words.js') && PAGE.includes('id="fw-search"') && PAGE.includes('id="fw-calls"') && PAGE.includes('EDGAR full-text search'));
  assert.match(GO, /id: "WORDS"[^}]*href: "\/filing-words.html"/); assert.match(GO, /id: "FSRCH"[^}]*#s-search"/);
});
