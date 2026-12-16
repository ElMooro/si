'use strict';
// Khalid, 2026-12-16: "Add all the indicators that would help pick a top, bottom and trend reversal"; "Next to indicators add an
// icon for Top, one for Bottom and one for Trend Reversal"; "One of the rate of change is supposed to show us trend reversal
// perfectly keep improving them until you achieve this. Test in in bitcoin"
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');
const crypto = require('node:crypto');
const T = require('../jh-chart-turns.js');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const LAYER = require('./fixtures/chart-turns/pairs.json');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const BARS = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(R, 'aws/ops/reports/8011-pattern-bars.json.gz')))).bars;
const own = (s) => { const d = BARS[s]; return d.t.map((t, i) => ({ time: t * 86400, open: d.o[i], high: d.h[i], low: d.l[i], close: d.c[i], volume: d.v[i] })); };

test('every study carries its tested record, and only those that beat chance are shown', () => {
  for (const d of T.DEFS) {
    const s = T.STATS[d.key];
    assert.ok(s && s.all && s.test && s.train, d.key + ' was tested');
    if (!s.ok) continue;
    if (d.side === 'rev') {
      assert.ok(s.all.up_pct > s.all.base_up && s.all.down_pct > s.all.base_down, d.key + ' beats any day both ways');
      assert.ok(s.test.pct >= 50, d.key + ' holds on the years it was not tuned on');
    } else {
      assert.ok(s.all.n >= 5 && s.all.pct >= 1.3 * s.all.base, d.key + ' beats chance');
      assert.ok(s.test.pct > s.test.base, d.key + ' holds on the years it was not tuned on');
    }
  }
  const shown = (side) => T.menuItems(side).map((x) => x.id).sort();
  assert.deepEqual(shown('top'), ['tcredt', 'tewd']);
  assert.deepEqual(shown('bottom'), ['tcredb', 'tftd', 'tvixs', 'tvixt', 'twrsi']);
  assert.deepEqual(shown('rev'), ['tfaber', 'troct']);
  for (const side of ['top', 'bottom']) for (const x of T.menuItems(side)) assert.match(x.label, /\d+% right, chance \d+%/);
  assert.match(T.label('troct'), /% right on Bitcoin$/);
});

test('the ROC trend switch was tuned on Bitcoin and checked on the years after', () => {
  const s = T.STATS.roct;
  assert.match(s.basis, /^Bitcoin daily since 2014/);
  assert.ok(s.test.pct >= 60, 'right on most switches in 2021-2026');
  assert.ok(T.detail('troct').includes('S&P 500 since 1996, same rule'), 'the S&P 500 record is shown too');
  const btc = T.marks({ bars: own('BTC-USD'), sym: 'BTC-USD', tf: '1d', ids: ['troct'] });
  assert.ok(btc.length >= 15, 'marks on Bitcoin');
  assert.ok(btc.every((m) => /^ROC (UP|DOWN)$/.test(m.text) && m.color === '#ffd600'));
  assert.equal(T.marks({ bars: own('^GSPC'), sym: '^GSPC', tf: '1d', ids: ['troct'] }).length, 0, 'kept off stocks, where it was chance');
});

test('marks draw from real bars, tops red above, bottoms green below, nothing on intraday', () => {
  const spx = own('^GSPC');
  const m = T.marks({ bars: spx, sym: '^GSPC', tf: '1d', ids: ['tftd', 'twrsi', 'tfaber'] });
  assert.ok(m.length > 30);
  for (const x of m) {
    if (x.position === 'belowBar') assert.equal(x.shape, 'arrowUp');
    if (/FTD|WEEKLY RSI/.test(x.text)) assert.equal(x.color, '#39ff14');
  }
  assert.ok(m.some((x) => x.text.startsWith('FTD') && new Date(x.time * 1000).toISOString().startsWith('2009-03')), 'March 2009 follow-through');
  assert.equal(T.marks({ bars: spx.slice(-500), sym: '^GSPC', tf: '5m', ids: ['tftd'] }).length, 0);
});

test('the chart has the three buttons beside Indicators, the menus and the marks hook', () => {
  const E = read('jh-chart-engine.js');
  for (const id of ['btn-ttop', 'btn-tbot', 'btn-trev']) assert.ok(E.includes("id='" + id + "'") || E.includes('id="' + id + '"') || E.includes('id=' + id), id);
  assert.ok(E.indexOf('btn-ind') < E.indexOf('btn-ttop') && E.indexOf('btn-ttop') < E.indexOf('btn-tbot') && E.indexOf('btn-tbot') < E.indexOf('btn-trev'));
  assert.ok(E.includes('if(typeof turnMarks==="function") mk=mk.concat(turnMarks(display));'));
  assert.ok(E.includes('function openTurnMenu(btn, side)'));
  for (const id of ['tftd', 'twrsi', 'tvixs', 'tvixt', 'tcredb', 'tcredt', 'tewd', 'tfaber', 'troct']) assert.ok(E.includes('{id:"' + id + '",'), id);
  const H = read('chart.html');
  assert.ok(H.includes('<script src="/jh-chart-turns.js?v=1"></script>'));
  assert.ok(H.indexOf('jh-chart-turns.js') < H.indexOf('jh-chart-engine.js?'));
  assert.ok(H.includes('&flc=20261216&trn=20261216b&'));
  assert.ok(E.includes("data-jh-findbar=1 data-turnmenu='"), 'the indicator search leaves the short menus alone');
  assert.ok(/SKIP_NAMES = \{[^}]*"jh-chart-turns\.js"/.test(read('scripts/reskin_site.py')), 'deploy reskin keeps the fluorescent marks');
});

test('the ledger takes this layer off onto fluorescent candles', () => {
  for (const f of ['jh-chart-engine.js', 'chart.html']) {
    const raw = read(f);
    assert.equal(sha(ledger.peelRsLine(raw, f)), LAYER[f].after, f + ' under the RS Line layer');
    assert.equal(sha(ledger.peelTurns(raw, f)), LAYER[f].before, f);
  }
});

test('the short-menu layer sits on RS Line and comes off cleanly', () => {
  const MENU = require('./fixtures/chart-turns-menu/pairs.json');
  const RSL = require('./fixtures/chart-rs-line/pairs.json');
  for (const f of ['jh-chart-engine.js', 'chart.html']) {
    const raw = read(f);
    assert.equal(sha(ledger.peelProTools(raw, f)), MENU[f].after, f + ' under the pro chart tools layer');
    assert.equal(sha(ledger.peelTurnsMenu(raw, f)), MENU[f].before, f);
    assert.equal(MENU[f].before, RSL[f].after, f + ' sits on RS Line');
  }
});
