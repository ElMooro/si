// 2026-12-23 (Khalid, Dec 23 03:36 UTC): the strict test result sits under each tested record on the pages where he decides.
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const root = path.join(__dirname, '..');
const read = (p) => fs.readFileSync(path.join(root, p), 'utf8');
const N = require('../jh-strict-note.js');

test('one line: a chip, what was tested, the engine words and a link to the strict test', () => {
  const h = N.html({ verdict: 'weak', words: 'After costs, 2011 on: 13.3% a year against 9.5%.' }, 'Top third of markets each month');
  assert.match(h, /data-st='weak'/); assert.match(h, /WEAK AFTER COSTS/); assert.match(h, /Top third of markets each month:/); assert.match(h, /proven-tools\.html#s-strict/);
  assert.strictEqual(N.html(null), ''); assert.strictEqual(N.html({ error: 'x', verdict: 'fails' }), '');
  assert.match(N.html({ verdict: 'x<y', words: '<b>' }), /x&lt;y/);
});

test('themes, combined score and regime board load it before their own script and draw it from the engine record', () => {
  for (const [page, js] of [['theme-heat.html', 'jh-theme-heat.js'], ['combined-score.html', 'jh-combined-score.js'], ['regime-board.html', 'jh-regime-board.js']]) {
    assert.match(read(page), new RegExp('jh-strict-note\\.js[^]*' + js.replace(/\./g, '\\.')), page);
    assert.match(read(js), /JHStrictNote/, js);
  }
  assert.match(read('jh-theme-heat.js'), /st\.published[^]*st\.fund_only/);
  assert.match(read('jh-buy-check.js'), /strictAth\(\)/);
});
