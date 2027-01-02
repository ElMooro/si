// Percent-change and trend reversal tools of Jan 2 2027 (jh-chart-turnx.js): no value or turn depends on a later bar, each has its record,
// and the menu beside Copp lists every one. Khalid: "Add whatever other metrics that my system dont have that measure percentage change as
// cappock" and "Also add any trend reversal tools that my system dont have".
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');
const R = path.join(__dirname, '..');
const X = require('../jh-chart-turnx.js');
const raw = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(R, 'aws/ops/reports/8011-pattern-bars.json.gz')))).bars.SPY;
const d = raw.t.map((t, i) => ({ time: t * 86400, open: raw.o[i] || raw.c[i], high: raw.h[i], low: raw.l[i], close: raw.c[i] })).filter((b) => b.close > 0);

test('thirteen tools, each with a record and a verdict', () => {
  assert.strictEqual(X.ids.length, 13);
  assert.strictEqual(X.record._tried, 13);
  for (const id of X.ids) { assert.ok(X.record[id] && X.record[id].verdict && X.record[id].text.length > 200, id); assert.match(X.tipText(id), /Copp stays the rule for buys/); }
  assert.ok(X.record.copp && X.record.copp.crises.length === 3);
});

test('nothing is known early: every value and turn on a shorter history equals the same bar on the full history', () => {
  const cut = d.length - 700;
  for (const id of X.ids) {
    const full = X.calc[id](d, 252), part = X.calc[id](d.slice(0, cut), 252);
    for (let i = 300; i < cut; i += 7) {
      const a = full.v[i], b = part.v[i];
      assert.ok((Number.isNaN(a) && Number.isNaN(b)) || Math.abs(a - b) < 1e-6 * (1 + Math.abs(a)), id + ' value at ' + i);
      assert.strictEqual(full.ev[i], part.ev[i], id + ' turn at ' + i);
    }
  }
});

test('the engine draws them in their own windows and the menu beside Copp lists all thirteen', () => {
  const eng = fs.readFileSync(path.join(R, 'jh-chart-engine.js'), 'utf8'), ui = fs.readFileSync(path.join(R, 'jh-fred-ui.js'), 'utf8');
  for (const id of X.ids) { assert.ok(eng.includes('{id:"' + id + '",'), id + ' in the indicator list'); assert.ok(ui.includes('["' + id + '",'), id + ' in the menu'); }
  assert.ok(eng.includes('o.k==="turnx"') && eng.includes('/jh-chart-turnx.js'));
  assert.ok(ui.includes('qs.appendChild(likeCoppButton())') && ui.includes('pin.appendChild(likeCoppButton())'));
});
