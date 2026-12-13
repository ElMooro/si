const test = require('node:test');
const assert = require('node:assert');
const { spxFrom } = require('../src/main/spxwatch');

test('S&P 500 screens keep the engine order, short labels and row tones', () => {
  const doc = { as_of: '2026-12-11', universe: { screened: 200, rule: 'largest 200' }, lists: [
    { id: 'dump_d1', title: 'Dumping this day', why: 'Biggest falls', n: 30, rows: [{ t: 'NVDA', n: 'NVIDIA', value: '-4.1%', note: '', d1: -4.1 }] },
    { id: 'bb_stretched', title: 'Stretched', why: 'x', n: 2, rows: [{ t: 'A', value: '+2.6 sigma' }, { t: 'B', value: '-2.4 sigma' }] },
    { id: 'floor', title: 'Floor', why: 'y', n: 0, rows: [] },
  ] };
  const x = spxFrom(doc);
  assert.deepStrictEqual(x.lists.map(l => l.label), ['Dump 1D', 'Stretched', 'Floor']);
  assert.strictEqual(x.lists[0].rows[0].tone, 'bad');
  assert.deepStrictEqual(x.lists[1].rows.map(r => r.tone), ['good', 'bad']);
  assert.strictEqual(x.screened, 200);
  assert.strictEqual(spxFrom({}), null);
});
