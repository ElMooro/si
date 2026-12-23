// research.html: growth from a tiny base is not printed as a pace, and a stopped paper writer is named.
const test = require('node:test'), assert = require('node:assert'), fs = require('fs'), path = require('path'), vm = require('vm');
const html = fs.readFileSync(path.join(__dirname, '..', 'research.html'), 'utf8');
const pick = n => html.match(new RegExp('^function ' + n + '\\(.*$', 'm'))[0];
const ctx = vm.createContext({ esc: s => String(s) });
vm.runInContext(['growth', 'pause', 'ulRow'].map(pick).join('\n'), ctx);
test('growth, distance from the high and missing values', () => {
  const row = ctx.ulRow({ t: 'SEPN', underlooked: 63.6, hp_score: 60, rev_yoy_pct: 13520.1, rule40: 13543, off_hi_pct: 0 });
  assert.match(row, /over 500%, tiny base/); assert.doesNotMatch(row, /<td>13543<\/td>/); assert.match(row, />at high</);
  const none = ctx.ulRow({ t: 'X', rev_yoy_pct: null, off_hi_pct: null }); assert.doesNotMatch(none, /—%/);
  assert.match(ctx.ulRow({ t: 'Y', rev_yoy_pct: 12.5, rule40: 40, off_hi_pct: -8 }), /12\.5%.*<td>40<\/td><td>-8%/);
});
test('a paper writer that stopped is named', () => {
  const I = { generated_at: '2026-12-23T15:05:03+00:00', papers: [{ date: '2026-09-02' }, { date: '2026-08-01' }] };
  assert.match(ctx.pause(I), /No new paper since 2026-09-02/);
  assert.equal(ctx.pause({ generated_at: '2026-09-03T00:00:00Z', papers: I.papers }), '');
});
