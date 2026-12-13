// The "This stock" compare blocks render from the engine's real document shape (shell.js functions, no DOM).
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const vm = require('vm');

const src = fs.readFileSync(path.join(__dirname, '../src/renderer/shell.js'), 'utf8').replace(/\r\n/g, '\n');
function grab(name) {
  const i = src.indexOf(name);
  assert.ok(i >= 0, name);
  let j = src.indexOf('\n}\n', i);
  if (src.slice(i, i + 6) === 'const ') j = src.indexOf(';\n', i);
  return src.slice(i, j + 2);
}
const code = ['function esc(s) { return String(s == null ? \'\' : s).replace(/&/g, \'&amp;\').replace(/</g, \'&lt;\').replace(/>/g, \'&gt;\').replace(/"/g, \'&quot;\'); }',
  grab('function usd('), grab('const pct1 ='), grab('const ptsTxt ='), grab('function cellsHtml('), grab('function sentenceCase('),
  grab('const cap1 ='), grab('const HOLD_TONE ='), grab('function compareVerdictHtml('), grab('const WIN_KEYS ='), grab('function shareWindowsHtml('),
  grab('function vsCell('), grab('function compareIndustryHtml('), grab('function compareRetailHtml('),
  'this.out = { compareVerdictHtml, shareWindowsHtml, compareIndustryHtml, compareRetailHtml };'].join('\n');
const ctx = {};
vm.runInNewContext(code, ctx);
const R = ctx.out;
const CMP = require('./fixtures-stockcompare.json');

test('verdict block names the better hold and says it is not a forecast', () => {
  const h = R.compareVerdictHtml(CMP);
  assert.match(h, /Stock, fund or S&amp;P 500/);
  assert.match(h, /not a forecast/);
  assert.ok(h.includes(CMP.verdict.choice === 'stock' ? 'NVDA' : CMP.verdict.hold.replace('&', '&amp;')));
});
test('share count windows: five cells, a window with no new count says so', () => {
  const h = R.shareWindowsHtml(CMP);
  for (const w of ['1 wk', '1 mo', '1 qtr', '6 mo', '1 yr']) assert.ok(h.includes(w), w);
  assert.ok(!/NaN|undefined/.test(h));
  const flat = JSON.parse(JSON.stringify(CMP));
  flat.shares.new_count_in.w1 = false;
  assert.match(R.shareWindowsHtml(flat), /no new count/);
});
test('industry block: rank, metrics against the industry, peers, fund against the S&P 500', () => {
  const h = R.compareIndustryHtml(CMP);
  assert.match(h, /number 1 of/);
  assert.match(h, /P\/E/);
  assert.match(h, /data-chart="TSM"|data-chart="AVGO"/);
  assert.match(h, /SMH against the S&amp;P 500/);
  assert.ok(!/NaN|undefined/.test(h));
});
test('retail block shows attention, never buying or selling', () => {
  const h = R.compareRetailHtml(CMP);
  assert.match(h, /Retail attention/);
  assert.match(h, /bought or sold/);
  assert.match(h, /srspark/);
  assert.ok(!/NaN|undefined/.test(h));
});
