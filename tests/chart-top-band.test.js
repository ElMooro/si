'use strict';
/* The moving market band across the top of the chart (Khalid, 2026-12-16 18:02 UTC + 18:03 UTC). */
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const T = require(path.join(R, 'jh-chart-topband.js'));

const DOC = {
  generated_at: '2026-12-16T18:30:00Z',
  items: [
    { id: 'bkx', grp: 'industry', label: 'KBW Bank', val: '120.00', chg_txt: '+3.10%', dir: 'up', flash: 'up', sym: '^BKX', tip: 'KBW Bank up' },
    { id: 'spx', grp: 'world', label: 'S&P 500', val: '6,700', chg_txt: '-1.90%', dir: 'down', flash: 'down', sym: '^GSPC' },
    { id: 'fedbs', grp: 'fed', label: 'Fed balance sheet', val: '$6.5T', chg_txt: '1W +0.1%', dir: 'up', href: '/liquidity.html', as_of: '2026-12-10', src: 'FRED WALCL' },
    { id: 'x', grp: 'movers', label: '<img src=x>', val: '+1%', dir: 'up', sym: 'X' },
  ],
};

test('S&P 500 comes first and each item carries its symbol or page', () => {
  const ids = T.ordered(DOC.items).map((x) => x.id);
  assert.equal(ids[0], 'spx');
  const html = T.rowHtml(DOC);
  assert.ok(html.indexOf('S&amp;P 500') < html.indexOf('KBW Bank'));
  assert.match(html, /data-sym="\^BKX"/);
  assert.match(html, /data-href="\/liquidity\.html"/);
  assert.match(html, /As of 2026-12-10\nSource: FRED WALCL/);
});

test('flashing items pulse green or red, colours follow the direction', () => {
  const html = T.rowHtml(DOC);
  assert.match(html, /class="tbi d-up tbf tbf-up" data-id="bkx"/);
  assert.match(html, /class="tbi d-down tbf tbf-down" data-id="spx"/);
  assert.match(html, /class="tbi d-up" data-id="fedbs"/);
  const js = read('jh-chart-topband.js');
  assert.match(js, /@keyframes jhTbUp\{[^}]*rgba\(57,255,20/);
  assert.match(js, /@keyframes jhTbDn\{[^}]*rgba\(255,23,68/);
});

test('text from the data file is escaped', () => {
  const html = T.rowHtml(DOC);
  assert.ok(!html.includes('<img'));
  assert.match(html, /&lt;img src=x&gt;/);
});

test('it reads one compact file, pauses on hover and opens symbols on this chart', () => {
  const js = read('jh-chart-topband.js');
  assert.equal(T.DOC, '/data/top-band.json');
  assert.match(js, /REFRESH_MS = 60000/);
  assert.match(js, /mouseenter[^\n]*S\.anim\.pause\(\)/);
  assert.match(js, /window\.jhGoSymbol\(sym\)/);
  assert.match(js, /main\.insertBefore\(el, stage\)/);
  assert.match(js, /prefers-reduced-motion/);
  assert.equal(T.rowHtml({ items: [] }), '');
});

test('chart.html loads the band once, and the layer comes off cleanly', () => {
  const html = read('chart.html');
  assert.equal(html.split('/jh-chart-topband.js?v=').length, 2);
  const ledger = require('./helpers/chart-macro-line-preservation.cjs');
  const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
  const L = require('./fixtures/chart-top-band/pairs.json');
  assert.equal(sha(ledger.peelRsLabelsOff(html, 'chart.html')), L['chart.html'].after, 'under the RS Line words-off layer');
  assert.equal(sha(ledger.peelTopBand(html, 'chart.html')), L['chart.html'].before);
});
