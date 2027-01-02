// Market reads on smart-money-footprints.html (jh-smart-money-reads.js), Khalid's 2026-12-16 ask: heat maps and the reads
// (risk on, risk off, panic, capitulation, extreme fear, extreme bullish and bearish, caution) for now and for the weeks ahead.
// The fixture is a real data/smart-money-reads.json written by justhodl-smart-money-reads.
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');

const R = path.join(__dirname, '..');
const M = require(path.join(R, 'jh-smart-money-reads.js'));
const DOC = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures/smart-money-reads/doc.json.gz'))).toString());
const page = fs.readFileSync(path.join(R, 'smart-money-footprints.html'), 'utf8');
const js = fs.readFileSync(path.join(R, 'jh-smart-money-reads.js'), 'utf8');

test('the page carries the reads and the shared heat maps, before every asset', () => {
  for (const id of ['smr-host', 'smr-status', 'smr-tiles', 'smr-reads', 'smr-detail', 'smr-analogs', 'smr-strip', 'smr-strip-key',
    'smr-years', 'smr-ryears', 'smr-gauges', 'smr-tells', 'smr-sources', 'smr-tip', 'smh-host', 'smh-status', 'smh-risk',
    'smh-flows', 'smh-years', 'smh-quarters', 'smh-mmf', 'smh-crowd-stocks', 'smh-etf-owned', 'smh-grid-stocks',
    'smh-crowd-funds', 'smh-grid-funds', 'smh-boards', 'smh-markets', 'smh-tip'])
    assert.ok(page.includes('id="' + id + '"'), id);
  for (const v of ['risk', 'stocks', 'funds', 'boards', 'markets']) assert.ok(page.includes('id="smh-v-' + v + '"'), v);
  assert.ok(page.indexOf('id="smr-host"') < page.indexOf('id="smh-host"'));
  assert.ok(page.indexOf('id="smh-host"') < page.indexOf('id="fp-assets"'));
  assert.ok(page.includes('/jh-smart-money-reads.js?v=') && page.includes('/jh-smart-money-heat.js?v='));
  assert.ok(/--acc:/.test(page) && /--line2:/.test(page), 'the heat maps use --acc and --line2');
});

test('every read is drawn with its record, the S&P 500 first', () => {
  const ids = DOC.reads.map(r => r.id);
  for (const id of ['risk_on', 'risk_off', 'caution', 'panic', 'capitulation', 'extreme_fear', 'extreme_bullish', 'extreme_bearish'])
    assert.ok(ids.includes(id), id);
  assert.equal(DOC.assets[0], 'S&P 500');
  const t = M.readsTable(DOC);
  for (const r of DOC.reads) assert.ok(t.includes('data-smr-read="' + r.id + '"'), r.id);
  assert.ok(/All weeks since \d{4}/.test(t));
  const tested = DOC.reads.find(r => (r.test || {}).weeks > 0);
  const d = M.readDetail(DOC, tested.id);
  assert.ok(d.indexOf('S&amp;P 500') < d.indexOf('Nasdaq'), 'S&P 500 first in the detail table');
  assert.ok(/Does it hold up\?/.test(d));
});

test('tiles say the mood, the weeks ahead and the S&P 500 distance from its high', () => {
  const h = M.tiles(DOC);
  assert.ok(h.includes('Smart money mood') && h.includes('The weeks ahead') && h.includes('from its 52-week high'));
  assert.ok(/History leans up|History leans down|No clear edge|Not enough history/.test(h));
});

test('the heat maps cover 1996 on, with a change-vs-a-year view', () => {
  const y = M.moodYears(DOC, 'mood'), yy = M.moodYears(DOC, 'yoy');
  assert.ok(y.includes('<b>1996</b>'));
  assert.ok(y.includes('vs year before'));
  assert.notEqual(y, yy);
  const s = M.stripSvg(DOC);
  assert.ok(s.startsWith('<svg') && s.includes('data-smr-tip'));
  assert.ok(M.readYears(DOC).includes('<b>1996</b>'));
  assert.ok(M.gaugesHtml(DOC).includes('fear gauge'));
  assert.ok(M.sourcesHtml(DOC).includes('<li>'));
});

test('the module only reads its own document and makes nothing up', () => {
  assert.ok(js.includes('data/smart-money-reads.json'));
  assert.ok(!/anthropic|openai|bedrock|wsts/i.test(js));
  assert.ok(!/Math\.random/.test(js));
});
