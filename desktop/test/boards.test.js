'use strict';
const test = require('node:test');
const assert = require('node:assert');
const B = require('../src/main/boards');

// Shape copied from data/smart-money-footprints.json (boards, market.footprints, assets.classes).
const row = (t, n, sec, mcap, score, verdict, extra) => ({ t, n, sec, mcap, score, verdict, n_legs: 6, n_buy: 2, n_sell: 1, prev_score: score, ...extra });
const DOC = {
  engine: 'justhodl-smart-money-footprints', as_of: '2026-12-10', generated_at: '2026-12-11T22:50:12+00:00',
  market: { footprints: { stocks: 4097, buying_share_pct: 28.0, selling_share_pct: 21.9 } },
  boards: {
    turned_buying: [row('CWT', 'Watermark Utilities', 'Utilities', 3173399919, 20.2, 'BUYING', { prev_score: 11.8 }),
      row('FTNT', 'Fortinet, Inc.', 'Technology', 126e9, 19.4, 'MIXED', { prev_score: 15.2 })],
    turned_selling: [row('BAD', 'Bad Co', 'Energy', 50e9, -22, 'SELLING', { prev_score: -8 })],
    confluence_buying: [row('JBS', 'Jbs N.V.', 'Consumer Defensive', 13596554260, 67.6, 'STRONG BUYING'), { t: 'not a ticker!', score: 1 }],
    confluence_selling: [row('NXT', 'Nextpower Inc.', 'Energy', 10276780264, -47.9, 'STRONG SELLING')],
    insider_buying: [row('GPRE', 'Green Plains Inc.', 'Basic Materials', 866501118, -4.6, 'MIXED', { ins_b: 4 })],
  },
  assets: { classes: [
    { id: 'metals', label: 'Gold, silver and metals', markets: 9, scored: 9, mean: -44.0, buying: 0, selling: 7, top: 'Gold miners', bottom: 'Copper' },
    { id: 'empty', label: 'Nothing scored', markets: 2, scored: 0, mean: null },
  ] },
};

test('boards: breadth line, every board, rows in the engine order', () => {
  const b = B.buildBoards(DOC);
  assert.strictEqual(b.breadth, '28% of stocks buying, 22% selling');
  assert.strictEqual(b.asOf, '2026-12-10');
  assert.deepStrictEqual(b.boards.map(x => x.id), ['turned', 'buying', 'selling', 'insiders', 'assets', 'bonds', 'world']);
  const by = Object.fromEntries(b.boards.map(x => [x.id, x]));
  // turned: buying and selling together, biggest company first, with the score it came from
  assert.deepStrictEqual(by.turned.rows.map(r => r.t), ['FTNT', 'BAD', 'CWT']);
  assert.strictEqual(by.turned.rows[2].sub, 'turned buying from +12 · Utilities · $3.2B');
  assert.strictEqual(by.turned.rows[1].tone, 'bad');
  assert.strictEqual(by.turned.rows[0].tone, 'warn');   // mixed verdict, score under 20
  // a malformed ticker is dropped, not shown
  assert.deepStrictEqual(by.buying.rows.map(r => r.t), ['JBS']);
  assert.strictEqual(by.buying.rows[0].value, '+68');
  assert.strictEqual(by.buying.rows[0].verdict, 'Strong buying');
  assert.strictEqual(by.selling.rows[0].value, '-48');
  assert.strictEqual(by.insiders.rows[0].sub, '4 insiders buying · Basic Materials · $867M');
  // an asset class the engine did not score is left out
  assert.strictEqual(by.assets.total, 1);
  assert.strictEqual(by.assets.rows[0].sub, '0 buying, 7 selling of 9 · best Gold miners · worst Copper');
  assert.strictEqual(B.buildBoards({}), null);
  assert.strictEqual(B.buildBoards(null), null);
});

test('boards: only the stocks the user charts or watches get a toast, once per engine day', async () => {
  assert.deepStrictEqual(B.turnsFor(DOC, ['cwt', 'AAPL']).map(x => [x.t, x.how]), [['CWT', 'buying']]);
  assert.deepStrictEqual(B.turnsFor(DOC, []), []);
  const kv = {};
  const store = { get: (k) => kv[k], set: (k, v) => { kv[k] = v; } };
  const toasts = [];
  const sb = new B.SmartBoards({ fetchDoc: async (p) => (p === B.DOC ? DOC : null), store, notify: (n) => toasts.push(n), symbols: () => ['CWT', 'BAD', 'NVDA'] });
  const st = await sb.refresh();
  assert.strictEqual(st.boards[0].total, 3);
  assert.deepStrictEqual(toasts.map(t => t.chart), ['CWT', 'BAD']);
  assert.match(toasts[0].title, /CWT: smart money turned buying/);
  assert.match(toasts[0].body, /Score \+20, was \+12/);
  await sb.refresh();
  assert.strictEqual(toasts.length, 2, 'the same turn is not told twice');
  kv.smTurnToasts = false;
  kv.smTurnSeen = {};
  await sb.refresh();
  assert.strictEqual(toasts.length, 2, 'switched off in the alerts menu');
  // no document: the last state stays
  const empty = new B.SmartBoards({ fetchDoc: async () => null, store });
  assert.strictEqual(await empty.refresh(), null);
});
