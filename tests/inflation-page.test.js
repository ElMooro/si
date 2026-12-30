'use strict';
// Inflation breakdown page (jh-inflation.js on inflation.html), from justhodl-inflation-breakdown (BLS CPI, Fed price gauges via FRED).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const I = require(path.join(R, 'jh-inflation.js'));
const PAGE = fs.readFileSync(path.join(R, 'inflation.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const row = (c, n, sec, lv, yoy, leaf) => ({ c, n, sec, lv, leaf: !!leaf, month: '2026-11', yoy, yoy_3m_ago: yoy - 0.2, yoy_1y_ago: yoy + 0.5, m1: yoy, m3: yoy + 0.3, m6: yoy, pct: 60, avg: 2.5 });
const DOC = {
  newest: '2026-11', counts: { items: 4 },
  rows: [row('SA0', 'All items', 'Headline measures', 0, 2.9), row('SA0L1E', 'Core', 'Headline measures', 0, 3.1), row('SEFH', 'Eggs', 'Food', 3, 25.4, 1), row('SETB01', 'Gasoline', 'Energy', 2, -4.2, 1)],
  hottest: [row('SEFH', 'Eggs', 'Food', 3, 25.4, 1)], coolest: [row('SETB01', 'Gasoline', 'Energy', 2, -4.2, 1)],
  lines: { SA0: Array.from({ length: 60 }, (_, i) => [String(2022 + Math.floor(i / 12)) + '-' + String(1 + i % 12).padStart(2, '0'), 2 + i * 0.02]) },
  m3: { SA0: [['2026-09', 3], ['2026-10', 2.8], ['2026-11', 2.7]] },
  breadth: [{ m: '2026-11', n: 60, hot: 23.3, fall: 10, acc: 45, mid: 2.6 }],
  gauges: [{ id: 'PCEPILFE', n: 'Core PCE prices (the Fed\'s target measure)', month: '2026-11', yoy: 2.8, m3: 2.6, yoy_1y_ago: 3.0, line: [['2025-01', 2.9], ['2026-11', 2.8]] }],
  years: Array.from({ length: 50 }, (_, i) => ({ y: 1977 + i, SA0: 3 + (i % 5), SA0L1E: 3, SAH1: 3.5, SASL2RS: 3 })),
  test: { early: { from: '1978-04', to: '1999-12', n: 260, base_up: 45, n_wide: 80, up_after_wide: 50, n_narrow: 70, down_after_narrow: 58 }, late: { from: '2000-01', to: '2026-05', n: 317, base_up: 48, n_wide: 90, up_after_wide: 52, n_narrow: 60, down_after_narrow: 55 }, verdict: 'only the narrow side held up', wide: 'no edge', narrow: 'held up in both periods' },
};

test('tiles and items table: all items first, groups as rows, colours by heat', () => {
  const t = I.tiles(DOC); assert.match(t, /2\.9%/); assert.match(t, /23%/); assert.match(t, /Core PCE/);
  const h = I.itemsHtml(DOC);
  assert.ok(h.indexOf("data-ib-c='SA0'") < h.indexOf("data-ib-c='SA0L1E'")); assert.match(h, /class='sec'/); assert.match(h, /class='dn'>25\.4%/); assert.match(h, /class='up'>-4\.2%/);
});

test('lines, bars, gauges, years and the test', () => {
  assert.match(I.lineSvg([{ k: 'yoy', n: 'x', c: '#f00', pts: DOC.lines.SA0 }], 800, {}), /data-ib-line='yoy'/);
  assert.match(I.lineSvg([{ k: 'yoy', n: 'x', c: '#f00', pts: [['2026-01', 1]] }], 800, {}), /Too few/);
  assert.match(I.barsHtml(DOC.hottest, 'sell'), /data-ib-c='SEFH'/);
  assert.match(I.gaugesHtml(DOC), /data-ib-g='PCEPILFE'/);
  assert.equal((I.yearsSvg(DOC.years, 800).match(/data-ib-y=/g) || []).length, 50);
  const tt = I.testHtml(DOC); assert.match(tt, /did not call higher/); assert.match(tt, /came before lower/); assert.equal((tt.match(/data-ib-t=/g) || []).length, 2);
});

test('the page and GO command are wired', () => {
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-inflation-breakdown">/);
  for (const id of ['s-items', 's-one', 's-hot', 's-breadth', 's-gauges', 's-years', 's-test', 's-method']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.ok(PAGE.indexOf('jh-inflation.js') < PAGE.indexOf('jh-nav-drawer.js'));
  assert.match(PAGE, /BLS\.gov cannot vouch/);
  assert.match(GO, /id: "INFL"[^\n]*href: "\/inflation\.html"/);
});
