'use strict';
// Central bank tone page (jh-cb-tone.js on cb-tone.html), from justhodl-cb-tone (BIS central bankers' speeches since 1996).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const C = require(path.join(R, 'jh-cb-tone.js'));
const PAGE = fs.readFileSync(path.join(R, 'cb-tone.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const months = (start, vals) => [start, vals];
const DOC = {
  newest: '2026-07-20', counts: { speeches: 21000, banks: 3 },
  rows: [{ b: 'FED', n: 'Federal Reserve', area: 'US', group: 'Americas', tone3: 0.22, tone3_y: 0.1, chg: 0.12, tone12: 0.15, rate: 4.25, rate_chg: -0.5, speeches: 2500, last: '2026-07-18', month: '2026-07' },
         { b: 'NORG', n: 'Norges Bank', area: 'NO', group: 'Europe', tone3: 0.6, speeches: 300, last: '2026-06-01', month: '2026-06' },
         { b: 'BOJ', n: 'Bank of Japan', area: 'JP', group: 'Asia-Pacific', tone3: -0.2, speeches: 600, last: '2025-01-01', month: '2025-01', stale: true }],
  hist: { FED: months('2020-01', Array.from({ length: 30 }, (_, i) => (i % 7 - 3) / 10)), global: months('2020-01', Array.from({ length: 30 }, () => 0.05)) },
  rates: { US: months('2020-01', Array.from({ length: 30 }, (_, i) => 1 + i / 10)) },
  years: { global: { 2020: 0.1, 2021: -0.1, 2022: 0.3 }, FED: { 2020: -0.2, 2021: 0, 2022: 0.4 } },
  test: { early: { n: 900, right: 560, share: 62, guess_share: 52, banks: 20 }, late: { n: 1200, right: 720, share: 60, guess_share: 51, banks: 25 }, verdict: 'held up in both periods' },
  recent: [{ d: '2026-07-18', b: 'FED', a: 'Jerome H Powell', t: 'Outlook', s: 0.3, u: 'https://www.bis.org/review/r260720a.htm' }, { d: '2026-07-10', b: 'BOJ', a: 'X', t: 'Payments', s: null, u: 'javascript:alert(1)' }],
};

test('tiles and the bank table, Fed first, faded stale rows', () => {
  const t = C.tiles(DOC); assert.match(t, /\+0\.22/); assert.match(t, /21,000/); assert.match(t, /held up in both periods/);
  const h = C.rowsHtml(DOC);
  assert.ok(h.indexOf("data-ct-b='FED'") < h.indexOf("data-ct-b='NORG'")); assert.match(h, /class='pick old' data-ct-b='BOJ'/); assert.match(h, /leans hawkish|hawkish/);
});

test('history in both modes, the global line, and years', () => {
  const s = C.chartSvg(DOC, 'FED', 'lvl', 800);
  assert.match(s, /data-ct-line='tone'/); assert.match(s, /data-ct-line='rate'/); assert.ok((s.match(/data-ct-m=/g) || []).length >= 20);
  assert.match(C.chartSvg(DOC, 'FED', 'chg', 800), /change on a year/);
  assert.match(C.chartSvg(DOC, 'global', 'lvl', 800), /data-ct-line='tone'/);
  assert.match(C.chartSvg(DOC, 'BOJ', 'lvl', 800), /Too few/);
  assert.equal((C.yearsHtml(DOC).match(/data-ct-y=/g) || []).length, 2);
});

test('test table and the newest speeches only link to the BIS', () => {
  const t = C.testHtml(DOC); assert.equal((t.match(/data-ct-t=/g) || []).length, 2); assert.match(t, /560 \(62%\)/);
  const r = C.recentHtml(DOC); assert.match(r, /href='https:\/\/www\.bis\.org\/review\/r260720a\.htm'/); assert.doesNotMatch(r, /javascript:/); assert.match(r, /too little policy talk/);
});

test('the page and GO command are wired, with the BIS credit', () => {
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-cb-tone">/);
  for (const id of ['s-banks', 's-one', 's-years', 's-test', 's-recent', 's-method', 'ct-credit', 'ct-words']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.ok(PAGE.indexOf('jh-cb-tone.js') < PAGE.indexOf('jh-nav-drawer.js'));
  assert.match(GO, /id: "CBTONE"[^\n]*href: "\/cb-tone\.html"/);
});
