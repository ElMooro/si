// Dec 17 (Khalid 18:04 UTC): "the tops tabs in my chart should reflect live price and the percentage change".
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const R = path.resolve(__dirname, '..');
const read = f => fs.readFileSync(path.join(R, f), 'utf8');
const sha = s => crypto.createHash('sha256').update(s).digest('hex');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');

test('tab prices keep refreshing with auto refresh off', () => {
  const eng = read('jh-chart-engine.js');
  assert.match(eng, /if\(tabQ\.busy \|\| replay\.on \|\| document\.hidden\) return;/);
  assert.ok(!/if\(tabQ\.busy \|\| !liveOn/.test(eng));
  assert.match(eng, /tabQuoteText\(q\)\{ var up=q\.chg>=0; return fmt\(q\.last\)\+" "\+\(up\?"\+":""\)\+\(q\.chg\*100\)\.toFixed\(2\)\+"%"; \}/);
  assert.match(read('chart.html'), /&dpro=20261217&tq=20261217&(?:dund=20261217&)?(?:rgy=20261217&)?(?:six=20261218&)?fit=/);
});

test('full screen and phone keep the tab line readable', () => {
  const ds = read('jh-chart-desk-side.js');
  assert.ok(!/html\.jh-fs body #tabbar\{display:none/.test(ds) && !/html\.jh-fs body #tabbar,/.test(ds), 'full screen no longer hides the tabs');
  assert.match(ds, /html\.jh-notabs body #tabbar\{display:none!important\}/);
  assert.match(ds, /em\.tperf\{display:none!important\}/, 'phone drops 1M / YTD so more tabs fit');
  assert.match(ds, /jh-tq-flash/);
});

test('the ledger takes this layer off first', () => {
  const L = require('./fixtures/chart-tab-live/pairs.json');
  for (const f of ['chart.html', 'jh-chart-engine.js']) {
    assert.equal(sha(ledger.peelDrawUndo(read(f), f)), L[f].after, f);   // Dec 17 drawing undo layer sits on top (tests/chart-draw-undo.test.js)
    assert.equal(sha(ledger.peelTabLive(read(f), f)), L[f].before, f);
  }
});
