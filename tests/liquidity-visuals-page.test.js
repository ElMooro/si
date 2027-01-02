// Khalid 2026-12-16: "This one too needs improvement and you need to implement visuals for easy data processing and
// analysis" (liquidity.html). jh-liquidity-visuals.js draws the read, a driver heat map and six charts from
// data/liquidity-history.json (engine justhodl-liquidity-history). Fixture: the engine's document built from the real
// record (ops 8260 inputs, 2026-12-16).
'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const zlib = require('zlib');
const path = require('path');
const ROOT = path.join(__dirname, '..');
const J = require(path.join(ROOT, 'jh-liquidity-visuals.js'));
const DOC = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'liquidity-visuals', 'liquidity-history.json.gz'))));
const SRC = fs.readFileSync(path.join(ROOT, 'jh-liquidity-visuals.js'), 'utf8');
const PAGE = fs.readFileSync(path.join(ROOT, 'liquidity.html'), 'utf8');

test('the kit is plain ASCII and skips the reskin', () => {
  assert.ok(!/[^\x00-\x7F]/.test(SRC), 'ASCII only');
  assert.match(SRC, /jh-reskin-skip/);
  assert.equal(J.DOC, '/data/liquidity-history.json');
});

test('the page mounts the visuals at the top, keeps the glance first and everything that was there', () => {
  const at = PAGE.indexOf('id="liquidity-visuals"');
  assert.ok(at > 0, 'mounted');
  assert.equal(PAGE.split('id="liquidity-visuals"').length - 1, 1);
  assert.ok(PAGE.indexOf('data-glance="liquidity"') < at, 'the glance stays first');
  assert.ok(at < PAGE.indexOf('<div class="page-header">'), 'above the older sections');
  assert.match(PAGE, /<script src="\/jh-liquidity-visuals\.js\?v=\d{8}[a-z]?" defer><\/script>/);
  for (const keep of ['id="jh-liquidity-research"', 'id="jh-liquidity-agent-research"', 'id="liquidity-legacy-panels"', 'id="chart-net-liq"', 'id="liquidity-pulse-panel"', 'data-jed="liquidity"', '/jh-pd-fails-strip.js', '/jh-liq-fails-panel.js']) {
    assert.ok(PAGE.includes(keep), keep);
  }
});

test('the read: word, tiles and what stocks did after weeks like this, from the document', () => {
  const M = J.readModel(DOC);
  assert.ok(['RISING', 'DRAINING', 'FLAT'].includes(M.word));
  const html = J.readHTML(DOC);
  assert.ok(html.includes(J.bn(DOC.now.net_bn)), 'net liquidity shown');
  assert.match(html, /S&amp;P 500 rose/);
  assert.match(html, /Bitcoin after weeks like this/);
  const after = DOC.now.spx_after.fwd_13w;
  assert.ok(html.includes(J.pc(after.mean_pct, 1, false)));
});

test('the heat map: every driver, every window, green means more liquidity', () => {
  const html = J.heatHTML(DOC);
  for (const row of DOC.heat) assert.ok(html.includes('data-key="' + row.key + '"'), row.key);
  assert.equal((html.match(/<tr data-key=/g) || []).length, DOC.heat.length);
  assert.ok(html.indexOf('data-key="net"') < html.indexOf('data-key="walcl"'), 'net liquidity first');
  assert.notEqual(J.heatColor(95), J.heatColor(5));
});

test('chart A: net liquidity with the S&P 500, back to 1996 through the monetary base', () => {
  const o = J.optMain(DOC, { leg: 'net', view: 'value', range: 0, spx: true, btc: true }, false);
  const names = o.series.map((s) => s.name);
  assert.equal(names[0], 'Net liquidity');
  assert.ok(names.some((n) => /Monetary base/.test(n)));
  assert.ok(names.includes('S&P 500') && names.includes('Bitcoin'));
  const base = o.series.find((s) => /Monetary base/.test(s.name));
  assert.equal(base.data[0][0], '1996-01-01');
  const net = o.series[0].data;
  assert.equal(net[net.length - 1][1], DOC.now.net_bn);
  const y = J.optMain(DOC, { leg: 'net', view: 'yoy', range: 5, spx: true, btc: false }, true);
  const last = y.series[0].data[y.series[0].data.length - 1][1];
  assert.ok(Math.abs(last - DOC.now.yoy_pct) < 0.05, 'YoY matches the read');
  for (const leg of ['walcl', 'tga', 'rrp', 'reserves', 'global_usd', 'm2']) {
    assert.ok(J.optMain(DOC, { leg, view: '13w', range: 10, spx: true, btc: false }, false).series[0].data.length > 100, leg);
  }
});

test('the other charts carry real series', () => {
  const st = J.optStack(DOC, { range: 0 }, false);
  assert.deepEqual(st.series.slice(0, 3).map((s) => s.stack), ['bs', 'bs', 'bs']);
  const lag = J.optLag(DOC, false);
  assert.equal(lag.xAxis.data.length, 53);
  const reg = J.optRegime(DOC, { horizon: 'fwd_13w' }, false);
  assert.equal(reg.series[0].name.slice(0, 7), 'S&P 500');
  assert.equal(reg.series[0].data[2].value, DOC.studies.spx.groups.rising.fwd_13w.mean_pct);
  const g = J.optGlobal(DOC, { range: 0 }, false);
  assert.equal(g.series.length, 4);
  const f = J.optFails(DOC, { range: 0 }, false);
  assert.equal(f.series[0].data[0][0].slice(0, 4), '1990');
});

test('the shell has every block and the switches', () => {
  const html = J.shellHTML(DOC, { main: { leg: 'net', view: 'value', range: 10, spx: true, btc: false }, stack: { range: 0 }, reg: { horizon: 'fwd_13w' }, glob: { range: 0 }, fails: { range: 99 } });
  for (const id of ['lqv-read', 'lqv-heat-card', 'lqv-main', 'lqv-stack', 'lqv-lag', 'lqv-reg', 'lqv-glob', 'lqv-fails']) assert.ok(html.includes('id="' + id + '"'), id);
  assert.match(html, /data-view="yoy"/);
  assert.match(html, /data-range="0"/);
});
