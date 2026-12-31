'use strict';
// Fed policy rule section on central-banks.html (jh-policy-rule.js), from justhodl-policy-rule (FRED).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const W = require(path.join(R, 'jh-policy-rule.js'));
const PAGE = fs.readFileSync(path.join(R, 'central-banks.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const rows = Array.from({ length: 443 }, (_, i) => { const y = 1990 + Math.floor(i / 12), m = 1 + i % 12; return [y + '-' + String(m).padStart(2, '0'), 3 + Math.sin(i / 30), 4 + Math.sin(i / 25), 4.5, 3.8, 2.5, 0.5]; });
const DOC = { cols: ['month', 'fed', 'taylor', 'balanced', 'inertial', 'core_pce', 'gap'], rows, years: [['2025', -1.65], ['2026', -2.8]],
  test: { loose: { early: { n_in: 83, n_rest: 169, moved_in: 47, moved_rest: 24, spx_in: 5.49, spx_rest: 9.44 }, late: { n_in: 167, n_rest: 12, moved_in: 41, moved_rest: 0, spx_in: 12.67, spx_rest: 17.89 }, verdict: 'too few months to judge' },
    tight: { early: { n_in: 71, n_rest: 181, moved_in: 55, moved_rest: 45, spx_in: 14.3, spx_rest: 5.72 }, verdict: 'too few months to judge' } } };

test('chart lines, years newest first and the test in plain words', () => {
  assert.equal((W.chartSvg(DOC, 900).match(/data-pr-line=/g) || []).length, 4);
  const y = W.yearsHtml(DOC); assert.ok(y.indexOf("data-pr-y='2026'") < y.indexOf("data-pr-y='2025'"));
  const t = W.testHtml(DOC); assert.match(t, /too few months on one side to judge/); assert.match(t, /93% of months/); assert.equal((t.match(/data-pr-t=/g) || []).length, 3);
});

test('the section and GO command are wired', () => {
  assert.ok(PAGE.includes('id="s-rule"') && PAGE.includes('id="pr-host"'));
  assert.ok(PAGE.indexOf('jh-policy-rule.js') < PAGE.indexOf('jh-nav-drawer.js'));
  assert.match(GO, /id: "TAYL"[^\n]*href: "\/central-banks\.html#s-rule"/);
});
