'use strict';
// jh-sell-rules.js: the When to sell page and the sell chip for other pages. Made-up documents with known answers.
const test = require('node:test');
const assert = require('node:assert/strict');
const S = require('../jh-sell-rules.js');

const rules = [{ id: 'a', name: 'Rule A', family: 'Stop loss' }, { id: 'b', name: 'Rule B', family: 'Take profit' }];
function st(rr, rrh, mean, mh, cv, cvh) { return { n: 100, rr, rr_hold: rrh, mean, mean_hold: mh, cvar5: cv, cvar5_hold: cvh }; }
const doc = {
  rules,
  records: {
    a: { all: { picks: st(0.9, 0.5, 0.1, 0.11, -0.2, -0.4) }, by_class: { stock: { picks: st(0.2, 0.5, 0.05, 0.1, -0.3, -0.35) } },
         verdict: { all: 'works', all_every: 'mixed', stock: 'hurts' },
         years: { picks: [[1996, 10, 0.1, 0.05, -0.2, -0.3], [1997, 12, 0.0, 0.1, -0.1, -0.2], [1998, 9, 0.2, 0.2, -0.3, -0.3]] } },
    b: { all: { picks: st(0.4, 0.5, 0.08, 0.11, -0.3, -0.4) }, by_class: { stock: { picks: st(0.7, 0.5, 0.1, 0.1, -0.2, -0.35) } },
         verdict: { all: 'hurts', all_every: 'hurts', stock: 'works' }, years: { picks: [] } },
  },
};

test('edge is reward for risk over holding', () => {
  assert.ok(Math.abs(S.edge(st(0.9, 0.5)) - 0.4) < 1e-12);
  assert.equal(S.edge(null), null);
  assert.equal(S.edge({ rr: null, rr_hold: 1 }), null);
});

test('rules ranked best first, overall and by class', () => {
  assert.deepEqual(S.rankRules(doc, 'picks', 'all').map(r => r.id), ['a', 'b']);
  assert.deepEqual(S.rankRules(doc, 'picks', 'stock').map(r => r.id), ['b', 'a']);
  assert.equal(S.rankRules(doc, 'picks', 'stock')[0].grade, 'works');
  assert.equal(S.rankRules(doc, 'all', 'all')[0].s, null);
});

test('year edges and change on a year', () => {
  const e = S.yearEdges(doc.records.a, 'picks', 'mean');
  assert.deepEqual(e.map(p => p.y), [1996, 1997, 1998]);
  assert.ok(Math.abs(e[0].e - 0.05) < 1e-12 && Math.abs(e[1].e + 0.1) < 1e-12);
  const c = S.yearEdges(doc.records.a, 'picks', 'cvar');
  assert.ok(Math.abs(c[0].e - 0.1) < 1e-12);
  const y = S.yoy(e);
  assert.equal(y[0].e, null);
  assert.ok(Math.abs(y[1].e + 0.15) < 1e-12);
});

const rows = [
  { t: 'AAPL', n: 'Apple', cls: 'stock', v: 'Watch', mc: 3e12, sp: true },
  { t: 'XOM', n: 'Exxon', cls: 'stock', v: 'Sell', why: 'Cut', mc: 5e11, sp: true, fire: ['a', 'b'] },
  { t: 'SPY', n: 'SPDR S&P 500', cls: 'fund', v: 'Hold', mc: 6e11 },
  { t: 'GLD', n: 'Gold', cls: 'commodity', v: 'Hold', mc: 1e11, pick: true },
];

test('S&P 500 fund first, then largest first; filters', () => {
  assert.deepEqual(S.filterRows(rows).map(r => r.t), ['SPY', 'AAPL', 'XOM', 'GLD']);
  assert.deepEqual(S.filterRows(rows, { sort: 'sell' }).map(r => r.t), ['SPY', 'XOM', 'AAPL', 'GLD']);
  assert.deepEqual(S.filterRows(rows, { cls: 'stock' }).map(r => r.t), ['AAPL', 'XOM']);
  assert.deepEqual(S.filterRows(rows, { v: 'Hold' }).map(r => r.t), ['SPY', 'GLD']);
  assert.deepEqual(S.filterRows(rows, { q: 'exx' }).map(r => r.t), ['XOM']);
  assert.deepEqual(S.filterRows(rows, { picks: true }).map(r => r.t), ['GLD']);
});

test('breadth counts S&P 500 members only', () => {
  assert.deepEqual(S.breadth(rows), { Sell: 1, Watch: 1, Hold: 0 });
});

test('chip says the verdict and why, and escapes', () => {
  const h = S.chipHtml(rows[1], { a: 'Rule A', b: 'Rule <B>' });
  assert.match(h, /Sell · Cut/);
  assert.match(h, /Rule A, Rule &lt;B&gt;/);
  assert.equal(S.chipHtml(null), '');
  assert.match(S.chipHtml(rows[2]), />Hold</);
});

test('classes where Sell cannot appear are named', () => {
  assert.equal(S.cannotSell({ can_sell: { stock: true, fund: false, index: false } }), "<b>Sell cannot appear for fund or index</b>, because fewer than two rules beat holding there in the test. The most those can read is Watch. ");
  assert.equal(S.cannotSell({ can_sell: { stock: true } }), '');
  assert.equal(S.cannotSell({}), '');
});

test('client decorates elements with data-sell-t', async () => {
  const added = [];
  const els = [{ getAttribute: () => 'brk.b', querySelector: () => null, insertAdjacentHTML: (w, h) => added.push(h) },
               { getAttribute: () => 'NOPE', querySelector: () => null, insertAdjacentHTML: (w, h) => added.push(h) }];
  const win = {
    location: { hostname: 'justhodl.ai' },
    fetch: async () => ({ ok: true, json: async () => ({ rules, rows: [{ t: 'BRK-B', v: 'Sell', why: 'Cut', fire: ['a'] }] }) }),
    document: { querySelectorAll: () => els },
  };
  const c = S.client(win);
  const n = await c.decorate();
  assert.equal(n, 2);
  assert.equal(added.length, 1);
  assert.match(added[0], /Sell · Cut/);
  assert.equal(c.get('BRK.B').v, 'Sell');
});

test('year chart draws a line per rule and handles nothing', () => {
  const svg = S.yearChart([{ color: '#fff', pts: S.yearEdges(doc.records.a, 'picks', 'mean') }]);
  assert.match(svg, /<svg/);
  assert.match(svg, /1996/);
  assert.match(S.yearChart([{ color: '#fff', pts: [] }]), /No years/);
});

test('auto mode puts a short chip after the ticker in each listed row, once', async () => {
  const S = require('../jh-sell-rules.js');
  function el(tag, attrs, kids) {
    const e = { tag, attrs: attrs || {}, kids: kids || [], html: [], textContent: '' };
    e.getAttribute = (k) => (k in e.attrs ? e.attrs[k] : null);
    e.querySelector = (q) => {
      if (q === 'th, td') return e.kids.find((k) => k.tag === 'th' || k.tag === 'td') || null;
      if (q === 'b') return e.kids.find((k) => k.tag === 'b') || null;
      if (q === '.jh-sell-chip') return e.chip || null;
      return null;
    };
    e.insertAdjacentHTML = (where, h) => { e.html.push([where, h]); const owner = e.parent || e; owner.chip = { getAttribute: () => /data-for="([^"]+)"/.exec(h)[1], remove: () => { owner.chip = null; } }; };
    e.kids.forEach((k) => { k.parent = e; });
    return e;
  }
  const b1 = el('b'); b1.textContent = 'AAPL';
  const r1 = el('tr', { 'data-s': 'SPY' }, [el('th', {}, [el('b')])]);
  const r2 = el('tr', {}, [el('td', {}, [b1])]);
  const r3 = el('tr', { 'data-s': 'ZZZZ' }, [el('th')]);
  const doc = { body: {}, querySelectorAll: () => [r1, r2, r3] };
  const data = { rules: [{ id: 'ma200', name: '200-day average' }], rows: [
    { t: 'SPY', v: 'Hold', fire: [] }, { t: 'AAPL', v: 'Sell', why: 'trend broke', fire: ['ma200'] }] };
  const win = { document: doc, location: { hostname: 'justhodl.ai' }, fetch: async () => ({ ok: true, json: async () => data }) };
  const c = S.client(win);
  await c.auto('tr');
  const spyCell = r1.kids[0], aaplCell = r2.kids[0];
  assert.equal(spyCell.kids[0].html.length, 1);
  assert.match(spyCell.kids[0].html[0][1], />Hold</);
  assert.equal(b1.html.length, 1);
  assert.match(b1.html[0][1], />Sell</);
  assert.doesNotMatch(b1.html[0][1], /trend broke</);
  assert.match(b1.html[0][1], /title="Sell \(trend broke\): 200-day average"/);
  assert.equal(r3.kids[0].html.length, 0);
  await c.auto('tr');
  assert.equal(b1.html.length, 1, 'no second chip when nothing changed');
  void aaplCell;
});
