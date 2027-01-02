'use strict';
// The proven share count block on the buyback desk (jh-proven-buybacks.js): the record from Picking models' strict test
// on members as they were, and today's top fifth by net share issuance, S&P 500 first.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const P = require(path.join(R, 'jh-proven-buybacks.js'));
const PAGE = fs.readFileSync(path.join(R, 'buybacks.html'), 'utf8');
const DOC = { as_of: '2026-12-23', test_source: { source: 'sharadar', text: 'Tested on S&P 500 members as they were each month.' },
  models: [{ id: 'vmq' }, { id: 'nsi', record: { strict: { verdict: 'after_costs', words: 'After costs, 2011 on: 15.1% a year against 12.4% for the field (t 2.47).',
    late: { net_ann: 0.151, base_ann: 0.124, net_worst: -0.268, base_worst: -0.251 } } } }] };
const rows = [];
for (let i = 0; i < 60; i++) rows.push({ t: 'T' + i, name: 'Co ' + i, sector: 'Tech', p: { nsi: i * 100 / 59 }, v: { nsi: (i - 30) / 300 } });
rows.push({ t: 'NONE', name: 'No rank', p: {}, v: {} });
const STOCKS = { as_of: '2026-12-23', rows };

test('the block sits above the heat map and loads after it', () => {
  const pb = PAGE.indexOf('id="pb"'), bh = PAGE.indexOf('id="bh"');
  assert.ok(pb > 0 && pb < bh);
  for (const id of ['pb-read', 'pb-record', 'pb-list']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  const s = PAGE.indexOf('/jh-proven-buybacks.js'), m = PAGE.indexOf('JHProvenBuybacks.mount(window)');
  assert.ok(s > PAGE.indexOf('JHBuybackHeat.mount(window)') && m > s);
});

test('leaders are the top fifth, highest rank first, and the share change reads plainly', () => {
  const L = P.leaders(STOCKS);
  assert.ok(L.length === 12 && L[0].t === 'T59' && L.every((r) => r.p.nsi >= 80), L.map((r) => r.t).join());
  assert.ok(Math.abs(P.shareChange(0.1) - (Math.exp(-0.1) - 1)) < 1e-12 && P.shareChange(null) === null);
  assert.match(P.headline(DOC, STOCKS), /^12 S&P 500 members are in the top fifth/);
});

test('the record shows the strict verdict, the field and the test source; the S&P 500 row comes first', () => {
  const rec = P.recordHtml(DOC);
  assert.match(rec, /Holds after costs/);
  assert.match(rec, /15\.1% vs 12\.4%/);
  assert.match(rec, /data-pb-src='sharadar'/);
  const tbl = P.tableHtml(DOC, STOCKS, false);
  const first = tbl.indexOf("data-pb-t='"), sp = tbl.indexOf("data-pb-t='SP500'");
  assert.equal(first, sp);
  assert.ok(tbl.indexOf("data-pb-t='T59'") > sp);
  assert.match(P.recordHtml({ models: [] }), /not published/);
});
