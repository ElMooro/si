// YTD % on the main chart shows every year - Khalid, Dec 28 2026 17:26 UTC: "Spy history stops at 29 dec 2025".
// The engine's YTD % change view dropped every bar before this January; each year is now measured from the year before's last close.
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const eng = fs.readFileSync(path.join(__dirname, '..', 'jh-chart-engine.js'), 'utf8');
const L = require('./fixtures/chart-ytd-all/pairs.json')['jh-chart-engine.js'];
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');

function computeChange() {
  const i = eng.indexOf('function computeChange'), j = eng.indexOf('if(m==="fromhigh"', i);
  return new Function('REVM', eng.slice(i, j) + 'return null;} return computeChange;')(undefined);
}

test('YTD % keeps every year, each from the last close of the year before', () => {
  const f = computeChange(), d = [];
  let t = Date.UTC(2019, 0, 7) / 1000;
  for (let k = 0; k < 400; k++) { d.push({ time: t, close: 100 * Math.pow(1.002, k) }); t += 7 * 86400; }
  const out = f(d, 'ytd');
  assert.strictEqual(out.length, d.length, 'no bar dropped');
  assert.strictEqual(out[0].value, 0);
  // the first bar of each later year is measured from the last bar of the year before
  for (let k = 1; k < d.length; k++) {
    const y0 = new Date(d[k - 1].time * 1000).getUTCFullYear(), y1 = new Date(d[k].time * 1000).getUTCFullYear();
    if (y1 !== y0) { assert.ok(Math.abs(out[k].value - 0.2) < 1e-9, out[k].value); assert.strictEqual(out[k].base_time, d[k - 1].time); }
  }
});

test('the edit is an engine ledger layer, peeled right after the newest', () => {
  assert.strictEqual(sha(ledger.peelSpxBox(eng, 'jh-chart-engine.js')), L.after);
  assert.strictEqual(sha(ledger.peelYtdAll(eng, 'jh-chart-engine.js')), L.before);
});
