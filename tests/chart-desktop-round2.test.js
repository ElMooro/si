'use strict';
// The owner, 2026-12-11, about the desktop app: "push the right axis to the edge", line and bars "dont change smoothly" in the
// change-from-a-year-ago, % change and change views, "add anything that would detect early trend reversal", "make sure the volume
// from chart.html is also there it should preload on chart", and a watchlist "like the tradingview watchlist".
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const ENGINE = read('jh-chart-engine.js'), HTML = read('chart.html'), WL = read('jh-tv-watchlist.js');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const Rev = require('../jh-chart-reversal.js');

// A plain falling-then-rising series (no market data is claimed by it): the low is at bar 60.
function vBars() {
  const bars = [];
  for (let i = 0; i < 120; i++) {
    const p = 100 + Math.sin(i / 7) * 3 - (i < 60 ? i * 0.3 : (120 - i) * 0.3);
    bars.push({ time: 1700000000 + i * 86400, open: p + 0.4 * Math.cos(i), high: p + 1.2, low: p - 1.2, close: p, volume: 1e6 * (1 + ((i * 37) % 11) / 5) });
  }
  return bars;
}

test('chart.html loads the reversal radar before the engine and re-fetches the engine and the watchlist', () => {
  const r = HTML.indexOf('<script src="/jh-chart-reversal.js?v=20261211-r1"></script>'), e = HTML.indexOf('<script src="/jh-chart-engine.js?');
  assert.ok(r > 0 && e > r, 'radar first, so the engine finds window.JHReversal');
  assert.equal(HTML.split('/jh-chart-reversal.js?').length, 2);
  assert.match(HTML, /\/jh-chart-engine\.js\?v=20261002ac-shelves[^"]*&bnk=20261207&dsk=20261211&us10y=20261021c/);
  assert.ok(HTML.includes('/jh-tv-watchlist.js?v=20261005-wl3&dsk=20261211"'));
});

test('the radar reads only bars up to each bar: a mark never moves when later bars arrive', () => {
  const bars = vBars(), full = Rev.scan(bars, {});
  assert.equal(full.score.length, bars.length);
  for (let k = 40; k <= bars.length; k++) {
    const part = Rev.scan(bars.slice(0, k), {});
    assert.deepEqual([part.score[k - 1].bull, part.score[k - 1].bear], [full.score[k - 1].bull, full.score[k - 1].bear], 'bar ' + (k - 1));
  }
  const up = full.events.filter((x) => x.dir === 1);
  assert.ok(up.some((x) => x.i >= 58 && x.i <= 70), 'a bottoming mark near the low');
  for (const s of full.score) assert.ok(s.bull >= 0 && s.bull <= Rev.KEYS.length && s.bear >= 0 && s.bear <= Rev.KEYS.length);
  const st = Rev.stats(full, 10);
  assert.equal(st.horizon, 10);
  assert.ok(st.bull.n >= 1 && st.bull.good <= st.bull.n);
});

test('the engine offers the radar and the score pane, off until chosen', () => {
  assert.equal(ENGINE.split('{id:"erev",n:"Early reversal radar",c:"#f0b429",on:0,k:"erev",cat:"Reversal"}').length, 2);
  assert.ok(/\{id:"erevs",n:"Reversal score",on:0,cat:"Reversal"/.test(ENGINE));
  for (const fn of ['function reversalScan(', 'function reversalSummary(', 'function reversalMarks(', 'window.jhToggleIndicator=', 'window.jhIndicatorOn=', 'window.jhReversalSummary='])
    assert.ok(ENGINE.includes(fn), fn);
});

test('every chart type draws in the change views, with the volume pane under it, and the axis sits at the edge', () => {
  assert.ok(ENGINE.includes('function paintChangeSeries(d,pct)') || ENGINE.includes('function paintChangeSeries(d, pct)'));
  assert.ok(ENGINE.includes('function paintChangeExtras(d, s, volShow, pct)'));
  assert.ok(ENGINE.includes('if(typeof paintChangeExtras==="function") paintChangeExtras(d, h, volShow, pct);'));
  assert.ok(ENGINE.includes('function rightPadBars('));
  assert.ok(/addCandlestickSeries/.test(ENGINE) && /addBarSeries/.test(ENGINE) && /addBaselineSeries/.test(ENGINE));
});

test('the ledger takes this layer off first: what stood before it is the chart as the bank tabs left it, byte for byte', () => {
  const row = require('./fixtures/chart-desktop-round2/pairs.json');
  assert.equal(sha(ENGINE), row['jh-chart-engine.js'].after);
  assert.equal(sha(HTML), row['chart.html'].after);
  const e0 = ledger.peelDeskEngine(ENGINE, 'jh-chart-engine.js'), h0 = ledger.peelDeskHtml(HTML, 'chart.html');
  assert.equal(sha(e0), 'e1dbfb39b52e95c9fce37ff9121093a305920a26d6632bbe204daab5b4a7c2e9');
  assert.equal(sha(h0), '1470494ff6410a4fe93c82b0c3cb5609c082ead0006d7731be71c166368ebb8d');
  assert.ok(!e0.includes('erev') && !h0.includes('jh-chart-reversal') && !h0.includes('&dsk='));
  assert.equal(ledger.peelDeskEngine(e0, 'jh-chart-engine.js'), e0);
  assert.equal(ledger.peelDeskHtml(ENGINE, 'jh-chart-engine.js'), ENGINE);
  assert.equal(sha(ledger.peelBankTabsEngine(ENGINE, 'jh-chart-engine.js')), '261ed998e2e9589e0a01d22f97a2974161bd0f7d4f27d8cbd348614ea4cfd09c');
  assert.equal(sha(ledger.peelBankTabsHtml(HTML, 'chart.html')), 'aa80b878840313229187ab6c99c7ba17f3b443a90e63eabd9b204e8af0e1c2b2');
});

test('the watchlist has TradingView columns, an up/down line, and opens a symbol in a chart of its own', () => {
  for (const c of ['["vol", "Vol", true]', '["rvol", "Rel vol", false]', '["rng", "Range", false]', '["ext", "Ext hrs", false]']) assert.ok(WL.includes(c), c);
  assert.ok(WL.includes('if (D.cols && D.cols.vol === undefined) D.cols.vol = true;'), 'the volume column turns on once; a user who turns it off keeps it off');
  assert.ok(WL.includes('root.jhDesktop.openChart(t, false)') && WL.includes('"/chart.html#s=" + encodeURIComponent(t)'));
  assert.ok(WL.includes('data-m="newtab"') && WL.includes('"auxclick"'));
  assert.ok(WL.includes('class="wl-sum"') && WL.includes('function paintSum()'));
  assert.ok(WL.includes('vavg: avgVol(b.slice(-21, -1))'), 'relative volume is today against the 20 bars before it');
});

test('the desktop menu has a Heatmaps section with every heatmap page', () => {
  const reg = JSON.parse(read('desktop/registry.json'));
  const s = reg.sections.find((x) => x.id === 'heatmaps');
  assert.ok(s && s.icon === 'heat');
  for (const it of ['desk:heat|Universe heatmap', 'page:/market-map.html|S&P 500 market map', 'page:/heatmap.html|Industry heatmap', 'desk:globalmacro|Global macro heatmap', 'desk:riskmap|Risk map', 'desk:corr|Correlation heatmap'])
    assert.ok(s.items.includes(it), it);
  for (const it of s.items.filter((x) => x.startsWith('page:'))) {
    const f = it.slice(6).split('|')[0].replace(/^\//, '');
    assert.ok(fs.existsSync(path.join(R, f.endsWith('/') ? f + 'index.html' : f)), f);
  }
});
