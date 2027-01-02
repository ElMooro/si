const test = require('node:test');
const assert = require('node:assert');
const { bondRows, worldRows, buildBoards } = require('../src/main/boards');

test('bond markets come in order with month and week flows summed over their funds', () => {
  const doc = { markets: [
    { id: 'hy_credit', cls: 'bonds', name: 'High-yield corporate bonds', score: 2.6, verdict: 'mixed', etfs: [{ t: 'HYG', aum: 15e9, w5: 1e8, w20: -4e8 }, { t: 'JNK', aum: 8e9, w5: 2e7, w20: -1e8 }] },
    { id: 'tbills', cls: 'bonds', name: 'Treasury bills and cash', score: 81.8, verdict: 'strong buying', etfs: [{ t: 'SGOV', aum: 5e10, w5: 3e9, w20: 7e9 }] },
    { id: 'sp500', cls: 'stocks', etfs: [] },
  ] };
  const rows = bondRows(doc);
  assert.deepStrictEqual(rows.map(r => r.id), ['tbills', 'hy_credit']);
  assert.strictEqual(rows[1].name, 'Junk bonds');
  assert.strictEqual(rows[1].m1, -5e8);
  assert.strictEqual(rows[1].chart, 'HYG');
  assert.strictEqual(rows[0].tone, 'good');
});

test('regions sum their US-listed funds and the United States comes first', () => {
  const doc = { columns: ['t', 'aum', 'w1', 'w5', 'w20', 'w60'], rows: [
    ['VGK', 2e10, 1e7, 5e7, 4e8, null], ['SPY', 6e11, -1e9, 2e9, -4e9, 1e10], ['VOO', 7e11, 1e9, 3e9, 9e9, 2e10], ['VNM', 5e8, 0, -1e6, -2e7, null],
  ] };
  const rows = worldRows(doc);
  assert.strictEqual(rows[0].id, 'us');
  assert.strictEqual(rows[0].m1, 5e9);
  assert.strictEqual(rows[0].m3, 3e10);
  assert.ok(rows.find(r => r.id === 'eu').m3 == null);
  assert.ok(/Vietnam/.test(rows.find(r => r.id === 'fm').tip));
  const b = buildBoards({ boards: {} }, { assets: null, etfs: doc });
  assert.strictEqual(b.boards.find(x => x.id === 'world').rows[0].id, 'us');
  assert.strictEqual(b.boards.find(x => x.id === 'bonds').total, 0);
});
