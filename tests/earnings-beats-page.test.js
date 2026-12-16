// jh-earnings-beats.js: beats, misses, a heat map and streaks on earnings.html and earnings-season.html
// (Khalid, 2026-12-16: "flag the companies that beat their earnings estimate and the ones who missed ... a heatmap for
// them also the companies that have been beating and the ones who have been underdelivering their estimate in a row").
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const vm = require('vm');

const ROOT = path.join(__dirname, '..');
const SRC = fs.readFileSync(path.join(ROOT, 'jh-earnings-beats.js'), 'utf8');
const DOC = JSON.parse(fs.readFileSync(path.join(ROOT, 'tests', 'fixtures', 'earnings-beats', 'doc.json'), 'utf8'));

function run(doc) {
  const attrs = {};
  const host = { innerHTML: '', setAttribute: (k, v) => { attrs[k] = v; }, getAttribute: k => attrs[k], addEventListener(_, f) { host.click = f; } };
  const ctx = {
    document: { getElementById: id => (id === 'ebt' ? host : null), head: { appendChild() {} }, createElement: () => ({}) },
    fetch: () => Promise.resolve({ ok: true, json: () => Promise.resolve(doc) }),
    Intl, Date, Math, String, Object, encodeURIComponent, Promise, JSON, isFinite, scrollY: 0, scrollTo() {},
  };
  ctx.window = ctx;
  vm.createContext(ctx);
  vm.runInContext(SRC, ctx);
  const press = (k, v) => host.click({ target: { closest: () => ({ getAttribute: a => (a === 'data-k' ? k : v) }) } });
  return new Promise(r => setTimeout(() => r({ host, ctx, press }), 20));
}

test('pages mount the section and load the module', () => {
  for (const f of ['earnings.html', 'earnings-season.html']) {
    const h = fs.readFileSync(path.join(ROOT, f), 'utf8');
    assert.match(h, /<div id="ebt" data-jh-own-order><\/div>/, f);
    assert.match(h, /<script src="\/jh-earnings-beats\.js\?v=\d+"><\/script>/, f);
  }
});

test('flags: newest reports, largest first, beat and miss marked, names escaped', async () => {
  const { host, press } = await run(DOC);
  const html = host.innerHTML;
  assert.match(html, /Beats, misses and streaks/);
  const order = [...html.matchAll(/<tr data-t="([A-Z]+)"><td class="l mu">\d+<\/td><td class="l"><a[^>]*>[A-Z]+<\/a><span class="eb-n">[^<]*<\/span><\/td><td>2026/g)].map(m => m[1]);
  assert.deepStrictEqual(order, ['BIG', 'MIS', 'TRN']);
  assert.ok(!/<b>Co<\/b>/.test(html), 'company name not escaped');
  press('flag', 'miss');
  const miss = [...host.innerHTML.matchAll(/<tr data-t="([A-Z]+)"><td class="l mu">\d+<\/td><td class="l"><a[^>]*>[A-Z]+<\/a><span class="eb-n">[^<]*<\/span><\/td><td>2026/g)].map(m => m[1]);
  assert.deepStrictEqual(miss, ['MIS']);
  assert.match(host.innerHTML, /<span class="eb-v m">Miss<\/span>/);
});

test('heat map: one row per company, colours by verdict, revenue switch', async () => {
  const { host, press } = await run(DOC);
  assert.match(host.innerHTML, /MIS Q3 2026: missed \(-8\.0%\)/);
  assert.match(host.innerHTML, /BIG Q3 2026: beat \(\+8\.0%\)/);
  assert.match(host.innerHTML, /rgba\(255,23,68/);
  press('hkind', 'rev');
  assert.match(host.innerHTML, /TRN Q2 2026: in line/);
  press('hcols', '40');
  assert.match(host.innerHTML, /repeat\(40,/);
});

test('streak boards: beating and missing in a row, run lengths', async () => {
  const { host, press } = await run(DOC);
  assert.match(host.innerHTML, /Beating in a row \(1\)/);
  assert.match(host.innerHTML, /Missing in a row \(1\)/);
  assert.match(host.innerHTML, /<tr data-t="BIG">[\s\S]*?<td class="up"><b>32<\/b><\/td>/);
  press('board', 'missing');
  assert.match(host.innerHTML, /<tr data-t="MIS">[\s\S]*?<td class="dn"><b>3<\/b><\/td>/);
  press('board', 'turned');
  assert.match(host.innerHTML, /<tr data-t="TRN">/);
});

test('history since 1996 with change on a year, seasons and years', async () => {
  const { host, press } = await run(DOC);
  assert.match(host.innerHTML, /How common runs are, every season since 1996/);
  assert.match(host.innerHTML, /<svg viewBox="0 0 900 260"/);
  press('hist', 'years');
  assert.match(host.innerHTML, /<b>2026<\/b>/);
  assert.match(host.innerHTML, /Change on a year/);
});

test('missing document shows a plain line', async () => {
  const { host } = await run(null);
  assert.match(host.innerHTML, /Not published yet/);
});
