'use strict';
/* His TradingView watchlists as icons on the right side, opposite GO (Khalid, 2026-12-26), and the page behind them. */
const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const R = (p) => fs.readFileSync(path.join(__dirname, '..', p), 'utf8');
const CAT = JSON.parse(R('scripts/watch_barometers/catalog.json'));

test('the site and the Windows app draw the same bar', () => {
  assert.equal(R('jh-watch-rail.js'), R('desktop/src/shared/watchrail.js'));
});

test('every list has a place: its group has a sign, and the page knows the group', () => {
  const src = R('jh-watch-rail.js');
  for (const [id] of CAT.groups) assert.match(src, new RegExp('\\b' + id + '\\s*:'), id);
  assert.equal(Object.keys(CAT.lists).length, 492);
});

test('the chart loads the bar beside its panels, not inside the Windows app, where the app has its own', () => {
  const go = R('jh-chart-bbgo.js');
  assert.match(go, /!window\.jhDesktop && document\.getElementById\("rrail"\)/);
  assert.match(go, /\/jh-watch-rail\.js\?v=/);
  assert.match(go, /id: "WBAR"[^\n]+href: "\/barometers\.html"/);
});

test('the scripts parse and the page asks only for the barometer files', () => {
  for (const f of ['jh-watch-rail.js', 'jh-barometers.js']) new vm.Script(R(f), { filename: f });
  const reads = R('jh-barometers.js').match(/data\/[a-z][a-z0-9/_-]*/g) || [];
  for (const r of reads) assert.match(r, /^data\/(watch-barometers|tv-watchlists)/, r);
});

test('the daily run is one of the timers the spend rules know, and writes only its own files', () => {
  assert.ok(JSON.parse(R('config/cadence-floor.json')).allow_workflows?.some((x) => x.file === 'watch-barometers.yml') || R('config/cadence-floor.json').includes('watch-barometers.yml'));
  assert.match(R('scripts/watch_barometers/store.py'), /assert allowed\(key, bucket\)/);
});
