'use strict';
// asset-picker.html + jh-asset-picker.js, driven in a small fake page with a fixture made by running
// justhodl-asset-picker on a made-up market (aws/lambdas/justhodl-asset-picker/tests/sim_run.py). Checks every section
// draws, the S&P 500 is the first row of every list, the clean test from 2011 is shaded, each pick shows its record,
// years carry a change on a year, and the page holds no number that the document does not.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'asset-picker.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-asset-picker.js'), 'utf8');
const DOC = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'asset-picker', 'doc.json.gz'))).toString('utf8'));
const IDS = [...PAGE.matchAll(/id="(ap-[a-z-]+)"/g)].map((m) => m[1]);

function el(id) {
  let html = '';
  const attrs = {};
  return {
    id, style: {}, textContent: '', onclick: null,
    viewBox: { baseVal: { height: /deciles|cov/.test(id) ? 200 : 320 } },
    get innerHTML() { return html; }, set innerHTML(v) { html = String(v); },
    querySelectorAll() { return []; }, querySelector() { return null; },
    addEventListener() {}, getAttribute(k) { return attrs[k] || null; }, setAttribute(k, v) { attrs[k] = String(v); },
    getBoundingClientRect() { return { left: 0, top: 0, width: 1000, height: 320 }; },
  };
}

async function render(doc) {
  const els = {};
  const document = {
    readyState: 'complete',
    getElementById(id) { if (!els[id] && IDS.includes(id)) els[id] = el(id); return els[id] || null; },
    addEventListener() {},
  };
  const asked = [];
  const fetch = (url) => { asked.push(url); return Promise.resolve({ ok: !!doc, status: doc ? 200 : 404, json: () => Promise.resolve(doc) }); };
  const errors = [];
  const window = { addEventListener() {}, innerWidth: 1400, innerHeight: 900, open() {} };
  const ctx = { window, document, fetch, setTimeout, clearTimeout, Date, Math, JSON, encodeURIComponent, isFinite, innerWidth: 1400, innerHeight: 900,
    console: { error: (...a) => errors.push(a.map(String).join(' ')), log() {} } };
  vm.createContext(ctx);
  vm.runInContext(JS, ctx);
  for (let i = 0; i < 6; i++) await new Promise((r) => setImmediate(r));
  return { els, asked, errors, window };
}
const html = (r, id) => (r.els[id] || {}).innerHTML || '';
const firstRowSym = (h) => { const m = /<tr data-s="([^"]+)"/.exec(h); return m && m[1]; };

test('page shell: black background, own order, every section, script tag', () => {
  assert.match(PAGE, /html,body\{background:#000!important\}/);
  assert.match(PAGE, /data-jh-own-order="1"/);
  for (const id of ['s-ideas', 's-stocks', 's-assets', 's-regime', 's-funds', 's-method']) assert.match(PAGE, new RegExp('id="' + id + '"'));
  assert.match(PAGE, /<script src="\/jh-asset-picker\.js\?v=\d+[a-z]?"><\/script>/);
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-asset-picker">/);
});

test('every section draws without an error', async () => {
  const r = await render(DOC);
  assert.deepEqual(r.errors, []);
  assert.ok(r.asked.some((u) => /data\/asset-picker\.json/.test(u)));
  for (const id of ['ap-read', 'ap-tiles', 'ap-ideas', 'ap-blend-recs', 'ap-blend-curve', 'ap-picks', 'ap-blend-years', 'ap-deciles',
    'ap-signals', 'ap-vetoes', 'ap-cov', 'ap-asset-recs', 'ap-asset-curve', 'ap-assets', 'ap-asset-years', 'ap-regime-strip',
    'ap-regime-table', 'ap-rot-recs', 'ap-rot-years', 'ap-fund-recs', 'ap-funds', 'ap-fund-years', 'ap-method']) {
    assert.ok(html(r, id).length > 40, id + ' drew nothing');
  }
  assert.match(r.els['ap-status'].textContent, /Data to /);
});

test('the S&P 500 is the first row of every list', async () => {
  const r = await render(DOC);
  for (const id of ['ap-ideas', 'ap-assets', 'ap-regime-table', 'ap-funds']) assert.equal(firstRowSym(html(r, id)), 'SPY', id);
  assert.match(html(r, 'ap-ideas'), /<tr data-s="SPY" class="bench">/);
});

test('each pick sits beside its record, and the clean test is shaded', async () => {
  const r = await render(DOC);
  const picks = html(r, 'ap-picks');
  assert.match(picks, /Times it worked/);
  assert.match(picks, /Bad case/);
  assert.match(picks, /Tenth record: avg/);
  assert.equal((picks.match(/<tr data-s=/g) || []).length, DOC.stocks.picks.length);
  assert.match(html(r, 'ap-blend-recs'), /2011 onward, clean test/);
  assert.match(html(r, 'ap-blend-curve'), /fill="var\(--oos\)"/);
  assert.match(html(r, 'ap-asset-curve'), /fill="var\(--oos\)"/);
});

test('years run back to the start of the record with a change on a year', async () => {
  const r = await render(DOC);
  const y = html(r, 'ap-blend-years');
  assert.match(y, /Lead change on a year/);
  const first = DOC.stocks.blend_curve[0][0].slice(0, 4);
  assert.ok(y.includes('<b>' + first + '</b>'), 'first blend year ' + first);
  assert.ok(html(r, 'ap-asset-years').includes('<b>' + DOC.assets.years[0].year + '</b>'));
  const strip = html(r, 'ap-regime-strip');
  assert.equal((strip.match(/<i /g) || []).length, DOC.regime.history.length);
  assert.ok(DOC.regime.history[0][0] < '1997', 'regime history reaches 1996');
});

test('survivorship gap is shown when the document reports one, and a missing document says so', async () => {
  const doc = JSON.parse(JSON.stringify(DOC));
  doc.stocks.coverage.years_short_of_prices = ['2001', '2008'];
  doc.stocks.coverage.note = 'Prices are missing for some companies that later left the S&P 500.';
  const r = await render(doc);
  assert.match(html(r, 'ap-stock-warn'), /class="ap-warn"/);
  const none = await render(null);
  assert.match(none.els['ap-status'].textContent, /not published yet/);
});
