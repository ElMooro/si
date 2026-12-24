// Khalid, 2026-12-23 03:36 UTC: "Keep working in improving my system and adding features to it to get it exactly how would hedge
// funds and institutional investors want it". Start of day (start-of-day.html, jh-start-of-day.js): the book, what needs a decision,
// what changed since the last visit, what is coming, and a pre-trade check on the portfolio engine's own math.
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const root = path.join(__dirname, '..');
const read = (p) => fs.readFileSync(path.join(root, p), 'utf8');
const S = require('../jh-start-of-day.js');

const docs = {
  dd: { as_of: '2026-12-21', conclusion: { stance: 'x' }, topics: [{ id: 'spy', name: 'S&P 500', label: 'Leans down, no tested edge', grade: 'D', verdict: 'no edge', call: 'down' },
    { id: 'btc', name: 'Bitcoin', label: 'Reduce', grade: 'C', verdict: 'weak edge', call: 'down' }] },
  sell: { as_of: '2026-12-22', rows: [{ t: 'SPY', v: 'Watch', why: 'Cut', r1d: -0.004, r3m: -0.05, lv: { stop8: 670.4 } }, { t: 'BTCUSD', v: 'Sell', why: 'Two rules', r1d: 0.07, r3m: -0.4, lv: {} }, { t: 'NVDA', v: 'Hold', why: '', r1d: 0.01, r3m: 0.1, lv: {} }] },
  crisis: { score: 86, band: 'STRESSED', alarm_at: 85 },
  bc: { screener: { top: ['NVDA'], near: ['MSTR'] } },
  earn: { upcoming: [{ t: 'NVDA', date: '2026-12-26', time: 'AMC', sp500: true, mcap_b: 4000, name: 'NVIDIA' }] },
  econ: { upcoming: [{ date: '2026-12-23', time_utc: '13:30', country: 'US', event: 'Core PCE', impact: 'HIGH', consensus: 2.8, unit: '%' }] },
};

test('the book: the saved mix, S&P 500 first, T-bills fill the rest; no saved mix falls back to the starting list', () => {
  const raw = JSON.stringify({ name: 'Core', books: { Core: [['NVDA', 20], ['SPY', 50]] }, amount: 100000 });
  const b = S.book(raw);
  assert.ok(b.saved); assert.deepStrictEqual(b.list, ['SPY', 'BILL', 'NVDA']); assert.ok(Math.abs(b.w.BILL - 0.3) < 1e-9);
  const f = S.book(null); assert.ok(!f.saved && f.list[0] === 'SPY' && Math.abs(Object.values(f.w).reduce((a, x) => a + x, 0) - 1) < 1e-9);
  const over = S.book(JSON.stringify({ name: 'A', books: { A: [['SPY', 80], ['TLT', 80]] } })); assert.ok(Math.abs(over.w.SPY - 0.5) < 1e-9 && !over.w.BILL);
});

test('rows join sell rules (coins by their USD symbol), the final decision, the buy checklist and earnings', () => {
  const b = S.book(JSON.stringify({ name: 'A', books: { A: [['SPY', 40], ['BTC', 20], ['NVDA', 20], ['MSTR', 10]] } }));
  const rs = S.rows(b, docs), by = Object.fromEntries(rs.map((r) => [r.s, r]));
  assert.strictEqual(by.BTC.sell.v, 'Sell'); assert.strictEqual(by.BTC.topic.label, 'Reduce');
  assert.strictEqual(by.NVDA.fit, 'fits'); assert.strictEqual(by.MSTR.fit, 'one rule away'); assert.strictEqual(by.NVDA.earn.date, '2026-12-26');
  assert.ok(by.BILL.cash);
  const h = S.holdHtml(rs, b); assert.match(h, /<tbody><tr data-s='SPY' class='bench'>/); assert.doesNotMatch(h, /NaN|undefined/);
});

test('needs you today: the crisis alarm first, then sells, earnings this week, tested down calls, then US releases', () => {
  const b = S.book(JSON.stringify({ name: 'A', books: { A: [['SPY', 40], ['BTC', 20], ['NVDA', 20]] } }));
  const a = S.asks(S.rows(b, docs), docs, '2026-12-23');
  assert.deepStrictEqual(a.map((x) => x.k), ['crisis', 'sell', 'earn', 'topic', 'macro']);
  assert.ok(!a.some((x) => x.s === 'SPY' && x.k === 'topic'), 'a call with no tested edge is not an ask');
  assert.match(S.asksHtml([]), /Nothing in your book needs a decision today/);
});

test('since the last visit: one snapshot a day on this device, changes in sell rules, decisions and the crisis band', () => {
  const b = S.book(JSON.stringify({ name: 'A', books: { A: [['SPY', 40], ['BTC', 20]] } }));
  const cur = S.snapOf(S.rows(b, docs), docs, '2026-12-23');
  const first = S.keepSnap(null, cur); assert.strictEqual(first.prev, null);
  const prev = { d: '2026-12-22', topics: { spy: 'Leans down, no tested edge', btc: 'Hold' }, hold: { SPY: 'Hold', BTC: 'Sell' }, crisis: 'ELEVATED' };
  const k = S.keepSnap(JSON.stringify([prev, { d: '2026-12-23', topics: {}, hold: {}, crisis: null }]), cur);
  assert.strictEqual(k.prev.d, '2026-12-22'); assert.strictEqual(JSON.parse(k.raw).length, 2);
  const ch = S.changes(k.prev, cur, docs.dd.topics);
  assert.deepStrictEqual(ch, ['S&P 500: sell rules moved from Hold to Watch.', 'Bitcoin: Hold \u2192 Reduce.', 'Crisis score band: ELEVATED \u2192 STRESSED.']);
  const many = []; for (let i = 1; i <= 14; i++) many.push({ d: '2026-12-' + String(i).padStart(2, '0'), topics: {}, hold: {} });
  assert.strictEqual(JSON.parse(S.keepSnap(JSON.stringify(many), cur).raw).length, 10);
});

test('pre-trade check: the new weight is taken evenly or from T-bills, weights still add to one, the verdict reads plainly', () => {
  const w = { SPY: 0.5, BILL: 0.3, BTC: 0.2 };
  const a = S.after(w, 'NVDA', 0.1, 'all'), b = S.after(w, 'NVDA', 0.1, 'bill'), c = S.after(w, 'BTC', -0.1, 'all');
  for (const x of [a, b, c]) assert.ok(Math.abs(Object.values(x).reduce((s, v) => s + v, 0) - 1) < 1e-9);
  assert.ok(Math.abs(a.NVDA - 0.1) < 1e-9 && Math.abs(a.SPY - 0.45) < 1e-9); assert.ok(Math.abs(b.BILL - 0.2) < 1e-9 && b.SPY === 0.5);
  assert.ok(Math.abs(c.BTC - 0.1) < 1e-9);
  const r = (mid, bad) => ({ y: { mid, bad, es: bad - 0.1, loss: 0.3 }, fall: -bad, bets: 2, share: { NVDA: 0.2 } });
  assert.strictEqual(S.judge(r(0.05, -0.2), r(0.07, -0.2)).v, 'better');
  assert.strictEqual(S.judge(r(0.05, -0.2), r(0.051, -0.3)).v, 'worse');
  assert.strictEqual(S.judge(r(0.05, -0.2), r(0.05, -0.2)).v, 'about the same');
  assert.doesNotMatch(S.checkHtml('NVDA', r(0.05, -0.2), r(0.07, -0.2), S.judge(r(0.05, -0.2), r(0.07, -0.2)), { from: 'all' }), /NaN|undefined/);
});

test('the page: sections in order, the portfolio math loads before the desk, menus and GO reach it', () => {
  const h = read('start-of-day.html');
  assert.match(h, /id="s-house"[^]*id="s-asks"[^]*id="s-hold"[^]*id="s-check"[^]*id="s-changes"[^]*id="s-events"[^]*id="s-trust"/);
  assert.match(h, /jh-portfolio-core\.js[^]*jh-portfolio-engine\.js[^]*jh-start-of-day\.js/);
  assert.match(read('jh-chart-bbgo.js'), /id: "SOD"[^\n]*start-of-day\.html/);
  assert.match(read('desktop/registry.json'), /page:\/start-of-day\.html\|/);
  assert.match(read('jh-tool-cats.js'), /\/start-of-day\.html/);
  assert.match(S.eventsHtml(docs, [{ s: 'NVDA' }], '2026-12-23'), /NVDA[^]*yours/);
});

test('coming rebalances and expiries come from the quarter-end engine', () => {
  const fd = JSON.parse(read('tests/fixtures/flow-dates/doc.json')), h = S.flowDatesHtml(fd, fd.as_of);
  assert.match(h, /flow-dates\.html/);
  assert.match(h, /Year-end/);
  assert.equal(S.flowDatesHtml(null, fd.as_of), '');
});

test('how old each source is: hours or days, more than two days marked late', () => {
  const now = Date.parse('2026-12-23T12:00:00Z');
  const a = S.ages({ dd: { generated_at: '2026-12-23T05:00:00Z' }, sell: { as_of: '2026-12-20' }, crisis: null }, now);
  const by = Object.fromEntries(a.map((x) => [x.k, x]));
  assert.ok(Math.abs(by.dd.h - 7) < 1e-9 && !by.dd.late); assert.ok(by.sell.late); assert.ok(by.crisis.late && by.crisis.h === null);
  const h = S.agesHtml(a); assert.match(h, /Final decisions: 7 hours old/); assert.match(h, /sd-age late' data-k='crisis'>Crisis score: not read/);
});

test('pre-trade check: the stress scenarios, book now against the book with the change', () => {
  const bench = { doc: { scenarios: [{ id: 'crisis', n: 'Financial crisis', months: 17 }] }, scen: (sc, size, w) => ({ all: w.GLD ? [-0.41, -0.43, -0.27] : [-0.49, -0.52, -0.34] }) };
  const rows = S.stress(bench, { SPY: 1 }, { SPY: 0.9, GLD: 0.1 });
  assert.deepStrictEqual(rows.map((r) => [r.id, r.a, r.b]), [['crisis', -0.49, -0.41]]);
  const h = S.stressHtml('GLD', rows); assert.match(h, /Financial crisis/); assert.match(h, /\+8\.0%/); assert.doesNotMatch(h, /NaN|undefined/);
  assert.strictEqual(S.stressHtml('GLD', []), '');
});

test('what moved the book: today weights over 1 day, 3 months, a year, against the S&P 500, biggest drag and help', () => {
  const rs = [{ s: 'SPY', w: 0.5, sell: { r1d: 0.01, r3m: -0.05, r12m: 0.08 } }, { s: 'BILL', w: 0.3, cash: true }, { s: 'BTC', w: 0.2, sell: { r1d: 0.05, r3m: -0.4, r12m: -0.45 } }];
  const p = S.perf(rs, 0.04, { r1d: 0.01, r3m: -0.05, r12m: 0.08 });
  assert.ok(Math.abs(p.spans.r3m.book - (0.5 * -0.05 + 0.3 * (Math.pow(1.04, 0.25) - 1) + 0.2 * -0.4)) < 1e-12);
  assert.strictEqual(p.spans.r3m.drag.s, 'BTC'); assert.strictEqual(p.spans.r1d.lift.s, 'BTC');
  const h = S.perfHtml(p); assert.match(h, /Your book, 3 months/); assert.match(h, /behind by/); assert.match(h, /most drag Bitcoin/); assert.doesNotMatch(h, /NaN|undefined/);
  const m = S.perf([{ s: 'XYZ', w: 1, sell: null }], 0.04, null); assert.deepStrictEqual(m.missing, ['XYZ']); assert.match(S.perfHtml(m), /No price record for XYZ/);
});

test('a holding the buy checklist or the final decision favors while the sell rules say sell or watch is named as a split', () => {
  const d2 = JSON.parse(JSON.stringify(docs)); d2.dd.topics.push({ id: 'gold', name: 'Gold', label: 'Hold more', grade: 'B', verdict: 'edge', call: 'up' });
  d2.sell.rows.push({ t: 'GLD', v: 'Watch', why: 'Cut', r1d: 0, r3m: 0, lv: {} }); d2.bc.screener.top.push('GLD');
  const b = S.book(JSON.stringify({ name: 'A', books: { A: [['SPY', 50], ['GLD', 20]] } }));
  const a = S.asks(S.rows(b, d2), d2, '2026-12-23'), sp = a.filter((x) => x.k === 'split');
  assert.strictEqual(sp.length, 1); assert.match(sp[0].t, /^Gold: the tools disagree\. The buy checklist \(fits\) and the final decision \(hold more\) point to buying, the sell rules say watch/);
});
