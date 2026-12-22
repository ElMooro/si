'use strict';
// /portfolio-engine.html (Khalid, 2026-12-22 04:12 UTC: "build an engine called portfolio ... i should have the option to add more
// as many as i want and even construct my own portfolio with weights and run all the different models").
// Fixture = a real build of justhodl-portfolio (Dec 21 prices), no holdings of anyone in it.
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const ROOT = path.join(__dirname, '..');
const P = require('../jh-portfolio-engine.js');
const read = (f) => fs.readFileSync(path.join(ROOT, f), 'utf8');
const doc = JSON.parse(read('tests/fixtures/portfolio-engine/doc.json')), past = JSON.parse(read('tests/fixtures/portfolio-engine/test.json'));
const A = {}; doc.assets.forEach((a) => { A[a.s] = a; });
const SEVEN = ['SPY', 'BILL', 'BTC', 'ETH', 'MSTR', 'BMNR', 'BTBT'];
const bench = P.Bench(doc, 4000), even = P.norm(P.even(SEVEN)).w, me = bench.read(even), sp = bench.read({ SPY: 1 });
const clean = (h, n) => { assert.ok(h && h.length > 40, n); assert.ok(!/NaN|undefined|\[object/.test(h), n); return h; };

test('any list of holdings becomes weights that add to one', () => {
  assert.equal(+P.even(SEVEN).reduce((a, x) => a + x[1], 0).toFixed(6), 100);
  const under = P.norm([['SPY', 60]]); assert.equal(+(under.w.SPY + under.w.BILL).toFixed(6), 1); // the missing part is T-bills
  const over = P.norm([['SPY', 150], ['GLD', 50]]); assert.equal(+over.w.SPY.toFixed(4), 0.75);
  assert.deepEqual(P.clean([['spy', 10], ['SPY', 5], ['<b>x', 3], ['GLD', -4]]), [['SPY', 10], ['BX', 3], ['GLD', 0]]);
  const back = P.fromWeights({ SPY: 0.33333, GLD: 0.33333, TLT: 0.33334 }, ['SPY']); assert.equal(+back.reduce((x, y) => x + y[1], 0).toFixed(6), 100); // rounding never leaves 100.1%
  assert.equal(P.clean(Array.from({ length: 60 }, (_, i) => ['T' + i, 1])).length, 40);
});

test('the mix is worked out in the browser from the published model and agrees with the engine', () => {
  const eng = A.SPY.r[2]; // the engine's own large run
  assert.ok(Math.abs(sp.h[2].mid - eng.mid) < 0.03 && Math.abs(sp.h[2].bad - eng.bad) < 0.03, [sp.h[2].mid, eng.mid]);
  const total = Object.values(me.share).reduce((a, b) => a + b, 0); assert.ok(Math.abs(total - 1) < 0.01, total);
  assert.ok(me.bets > 1 && me.bets < 3, me.bets); // five of the seven are the same bet
  for (const h of me.h) assert.ok(h.bad < h.mid && h.mid < h.good && h.loss >= 0 && h.loss <= 1);
});

test('every block draws, S&P 500 first', () => {
  clean(P.marketHtml(doc), 'market'); clean(P.tilesHtml(me, sp, 1000), 'tiles'); clean(P.sayHtml(me, sp, even, doc, A), 'say'); clean(P.holdRow('MSTR', 14, A.MSTR.r, 0.2, [-1, 1.5], A, '', 100), 'row');
  const rows = [{ n: 'S&amp;P 500', w: { SPY: 1 }, c: 'bench' }, { n: 'My mix', w: even }];
  const scen = clean(P.scenTable(doc, bench, rows, 1, A, null), 'scenarios');
  for (const n of ['Recession', 'Black swan', 'Financial crisis', 'Boom', 'Large Fed liquidity injection', 'Fed tightening']) assert.ok(scen.includes(n), n);
  assert.ok(/%<\/b>\*/.test(scen), 'coin results without a real record carry a star');
  clean(P.replayHtml(doc, bench, rows, A), 'replays'); clean(P.hedgeHtml(doc, A), 'hedges'); clean(P.companyHtml(doc, A), 'companies'); clean(P.assumeHtml(doc), 'assumes'); clean(P.linkHtml(doc), 'links'); clean(P.whyScen(doc), 'why'); clean(P.wrongHtml(doc), 'wrong');
  for (const g of ['cautious', 'balanced', 'aggressive']) assert.equal((clean(P.methodsHtml(doc, g), g).match(/<tr class/g) || []).length, 9);
  const era = clean(P.eraTable(doc, 'wide'), 'eras'); assert.ok(era.indexOf('S&amp;P 500') < era.indexOf('Suggested mix'));
  clean(P.forecastHtml(doc), 'forecasts'); clean(P.stackHtml(past.weights.wide), 'weights'); clean(P.yearTable(past.books.wide), 'years'); clean(P.verdict(doc).html, 'verdict');
});

test('suggested changes improve the reward for risk and shrink the bad year, biggest help first', () => {
  const x = P.ideas(bench, even, ['TLT', 'GLD', 'IEF', 'DBMF', 'TAIL']), l = P.pickIdeas(x, 6);
  assert.ok(l.length >= 3);
  l.forEach((t, i) => { assert.ok(t.dRr > 0 && t.dEs > 0); if (i) assert.ok(l[i - 1].dRr >= t.dRr); const s = Object.values(t.w).reduce((a, b) => a + b, 0); assert.ok(Math.abs(s - 1) < 1e-6); });
  assert.ok(P.ideaText(l[0], A).startsWith('Move ') || P.ideaText(l[0], A).startsWith('Add '));
  clean(P.ideasHtml(l, x.base, A), 'ideas');
});

test('holdings stay on the device and in his private account, never in a public file or a request', () => {
  const js = read('jh-portfolio-engine.js'), html = read('portfolio-engine.html'), nav = read('jh-nav-drawer.js');
  assert.ok(!/method\s*:|sendBeacon|XMLHttpRequest|FormData/.test(js), 'the page only reads');
  assert.ok(/SYNC_EXTRA[^\n]*jh-portfolio-mix/.test(nav) || nav.includes('jh-portfolio-mix'));
  assert.ok(!/amount|holdings/i.test(JSON.stringify(Object.keys(doc))));
  assert.ok(html.includes('places no trades') && html.includes('data-jh-own-order'));
});

test('saved mixes survive a broken or foreign store', () => {
  assert.deepEqual(P.readStore('{bad').books, {});
  const s = P.readStore(JSON.stringify({ name: 'x', books: { 'My mix': [['SPY', 50], ['GLD', 50]] }, goal: 'wild', cap: 900, amount: -5 }));
  assert.equal(s.goal, 'balanced'); assert.equal(s.cap, 100); assert.equal(s.amount, null); assert.equal(s.books['My mix'].length, 2);
});
