// "What kind of stock / its record / how far it has run / in conditions like now" renders from a real profile
// (stockodds.js on recorded data) with shell.js's own functions, no DOM.
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const vm = require('vm');
const SO = require('../src/main/stockodds');

const src = fs.readFileSync(path.join(__dirname, '../src/renderer/shell.js'), 'utf8').replace(/\r\n/g, '\n');
function grab(name) {
  const i = src.indexOf(name);
  assert.ok(i >= 0, name);
  let j = src.indexOf('\n}\n', i);
  if (src.slice(i, i + 6) === 'const ') j = src.indexOf(';\n', i);
  return src.slice(i, j + 2);
}
const code = ['function esc(s) { return String(s == null ? \'\' : s).replace(/&/g, \'&amp;\').replace(/</g, \'&lt;\').replace(/>/g, \'&gt;\').replace(/"/g, \'&quot;\'); }',
  grab('const pct1 ='), grab('const toneOf ='), grab('function cellsHtml('), grab('const VTONE ='), grab('const VWORD ='),
  grab('function oddsRow('), grab('function profileHtml('), 'this.out = { profileHtml };'].join('\n');
const ctx = {};
vm.runInNewContext(code, ctx);
const FX = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures', 'category-odds.json'), 'utf8'));
const CMP = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures', 'compare-AAPL.json'), 'utf8'));
const bars = Object.keys(FX.spx).sort().map(k => ({ t: Date.parse(k + '-15T00:00:00Z'), c: FX.spx[k] }));

test('profile block: kind chips, record, run, odds table and the honest record line', () => {
  const p = SO.profileFrom({ t: 'AAPL', cmp: CMP, issuance: { divYield: 0.4 }, bars, odds: FX.odds, calendar: FX.calendar });
  const h = ctx.out.profileHtml(p);
  for (const w of ['What kind of stock', 'Blue chip', 'Industry leader', 'Its record', 'How far it has run', 'In conditions like now', '1 quarter', 'S&amp;P 500']) assert.ok(h.includes(w), w);
  assert.match(h, /when history favored/);
  assert.ok(!/NaN|undefined|null%/.test(h), h.slice(0, 400));
  assert.strictEqual(ctx.out.profileHtml(null), '');
});
