'use strict';
// The buyback heat maps on Buyback accounting research (jh-buyback-heat.js) against a real data/buyback-heat.json built by
// justhodl-buyback-heat's bh_build.py (tests/fixtures/buyback-heat/README.md says how).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const H = require(path.join(R, 'jh-buyback-heat.js'));
const load = (f) => JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'buyback-heat', f))).toString('utf8'));
const DOC = load('doc.json.gz'), YD = load('years.json.gz');
const PAGE = fs.readFileSync(path.join(R, 'buybacks.html'), 'utf8');
const tiles = (svg) => [...svg.matchAll(/data-bh-t="([^"]*)" data-bh-tip="([^"]*)"/g)].map((m) => ({ t: m[1], tip: m[2] }));

test('the page carries the heat map first, every block it fills, and keeps the research table', () => {
  const sec = PAGE.indexOf('id="bh"'), board = PAGE.indexOf('id="board"');
  assert.ok(sec > 0 && sec < board);
  for (const id of ['bh-read', 'bh-tiles', 'bh-tip', 'bh-detail', 'bh-map', 'bh-list', 'bh-years', 'bh-sectors', 'bh-fed', 'bh-status']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  for (const v of H.VIEWS) assert.ok(PAGE.includes('data-bh-view="' + v[0] + '"'), v[0]);
  for (const m of H.MEASURES) assert.ok(PAGE.includes('data-bh-m="' + m[0] + '"'), m[0]);
  for (const u of H.UNIVERSES) assert.ok(PAGE.includes('data-bh-uni="' + u[0] + '"'), u[0]);
  const s = PAGE.indexOf('/jh-buyback-heat.js'), m = PAGE.indexOf('JHBuybackHeat.mount(window)');
  assert.ok(s > 0 && m > s && m < PAGE.indexOf('JHStatementDesk.start'));
  assert.match(PAGE, /--bg:#000/);
});

test('tiles read the S&P 500 today, the last full year and the Fed', () => {
  const html = H.tilesHtml(DOC);
  for (const k of ['S&amp;P 500 share count, 1 year', 'Members shrinking', 'Net buyback yield', 'Stock pay vs buybacks', 'Last full year', 'Fed: all US companies']) assert.ok(html.includes(k), k);
  assert.ok(DOC.headline.text.startsWith('S&P 500 share count'));
  assert.match(H.statusHtml(DOC), /share flows desk/);
});

test('the S&P 500 map has a tile per member, grouped by sector, biggest first, tips naming the measure', () => {
  for (const m of H.MEASURES) {
    const t = tiles(H.nowMap(DOC, 'sp500', m[0]));
    assert.ok(t.length >= 450, m[0] + ' ' + t.length);
    assert.ok(t.every((x) => x.tip.includes(m[1].replace('&', '&amp;'))), m[0]);
  }
  const svg = H.nowMap(DOC, 'sp500', 'sh_yoy');
  assert.ok(svg.includes('class="bh-gl"') && svg.includes('>Technology<'));
  const first = tiles(svg)[0].t;
  assert.equal(first, DOC.now.sp500[0][0]);
  assert.ok(tiles(H.nowMap(DOC, 'issuers', 'sh_yoy')).length >= 150);
  assert.ok(tiles(H.nowMap(DOC, 'others', 'net_yield')).length >= 50);
});

test('the companies list puts the S&P 500 leaders on top and shows more on request', () => {
  const html = H.nowTable(DOC, 'sp500', false);
  const rows = [...html.matchAll(/<tr data-bh-t="([^"]+)"/g)].map((m) => m[1]);
  assert.equal(rows.length, 30);
  assert.deepEqual(rows.slice(0, 5), DOC.now.sp500.slice(0, 5).map((r) => r[0]));
  const mc = DOC.now.sp500.slice(0, 30).map((r) => r[3]);
  assert.ok(mc.every((v, i) => i === 0 || v <= mc[i - 1]));
  assert.match(html, /data-bh-all="1"/);
  assert.equal([...H.nowTable(DOC, 'sp500', true).matchAll(/<tr data-bh-t=/g)].length, DOC.now.sp500.length);
});

test('since 1996: S&P 500 row first, sectors, then companies; level and change on the year', () => {
  for (const meas of ['chg', 'payout', 'net']) for (const mode of ['level', 'yoy']) {
    const html = H.yearsHtml(DOC, YD, meas, mode, false);
    assert.match(html, /<th[^>]*>(<i>)?1996/, meas + mode);
    const sp = html.indexOf('<b>S&P 500</b>'), sector = html.indexOf('>Technology<'), co = html.indexOf('data-bh-t="' + YD.rows[0][0] + '"');
    assert.ok(sp > 0 && sp < sector && sector < co, meas + mode);
  }
  const lvl = H.yearsHtml(DOC, YD, 'chg', 'level', false);
  assert.match(lvl, /S&P 500 members shrinking, %/);
  assert.match(lvl, /bh-turn/);
  assert.match(H.yearsHtml(DOC, null, 'chg', 'level', false), /Loading each company/);
});

test('sectors grid starts with the S&P 500 and lists every sector', () => {
  const html = H.sectorsHtml(DOC);
  assert.ok(html.indexOf('S&amp;P 500') < html.indexOf('Technology'));
  for (const s of DOC.now.sectors) assert.ok(html.includes('>' + s.s.replace('&', '&amp;') + '<'), s.s);
});

test('the Fed chart draws every year it has and a change strip from 1996', () => {
  const html = H.fedHtml(DOC, false);
  assert.match(html, /<svg class="bh-fed"/);
  assert.equal([...html.matchAll(/<rect /g)].length, DOC.z1.years.length);
  assert.match(html, /Change on the year before/);
  assert.match(H.fedHtml({ z1: {} }), /did not load/);
});

test('a company opens its own years and today’s figures', () => {
  const t = YD.rows[0][0];
  const html = H.detailHtml(DOC, YD, t);
  assert.ok(html.includes('<b>' + t + '</b>') && html.includes('bh-strip'));
});

test('colours: green for fewer shares or more bought back, red for dilution', () => {
  assert.match(H.heat(4, 4), /rgb\(22,163,110\)/);
  assert.match(H.heat(-4, 4), /rgb\(205,64,52\)/);
  assert.equal(H.heat(null, 4), '#161616');
});
