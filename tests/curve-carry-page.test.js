const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const W = require('../jh-curve-carry.js');
const PAGE = fs.readFileSync(path.join(__dirname, '..', 'yield-curve.html'), 'utf8');
const hist = Array.from({ length: 120 }, (_, i) => [String(1990 + Math.floor(i / 12)) + '-' + String(1 + i % 12).padStart(2, '0'), 1 + Math.sin(i / 10), 2 + Math.cos(i / 15), i > 60 ? 2.5 : null, 1.2]);
const DOC = {
  day: '2026-12-24', now: [1, 2, 3, 5, 7, 10, 20, 30].map((n) => ({ n, yield: 3.5 + n / 20, carry_roll: n / 10 - 0.2, breakeven_bp: n, per_duration: (n / 10 - 0.2) / (n - 0.25) })),
  year_ago: { 10: 0.4 }, hist,
  test: { maturity: { 10: { early: { hi: 3.1, rest: 1.2 }, late: { hi: 2.0, rest: 0.4 }, verdict: 'held up in both periods' } }, pick: { early: { best: 12.1, mix: 8.0 }, late: { best: 5.5, mix: 6.1 }, verdict: 'no edge' } },
};

test('today table and the line chart', () => {
  const h = W.nowHtml(DOC);
  assert.equal((h.match(/data-cc-n=/g) || []).length, 8);
  assert.match(h, /★/);
  assert.equal((W.histSvg(DOC, 900).match(/data-cc-line=/g) || []).length, 3);
});

test('the test table names its verdicts', () => {
  const t = W.testHtml(DOC);
  assert.equal((t.match(/data-cc-t=/g) || []).length, 7);
  assert.match(t, /held up in both periods/);
  assert.match(t, /no edge/);
});

test('the page holds the section and loads the script', () => {
  assert.ok(PAGE.includes('id="s-carry"') && PAGE.includes('id="cc-host"') && PAGE.includes('/jh-curve-carry.js'));
});
