// The S&P 500 drop box on chart.html (Khalid, Dec 30 2026 15:23 UTC: "add more sp 500 indicator to my chart under a drop box sp500 also
// add ccc semi worst indicator there and financial conditions indicator and us treasuries total fails to deliver and fails to receive").
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const S = require('../jh-chart-spx.js');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const eng = read('jh-chart-engine.js');
const L = require('./fixtures/chart-spx-box/pairs.json')['jh-chart-engine.js'];
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const DAY = 86400, day = (s) => Date.parse(s + 'T00:00:00Z') / 1000, iso = (t) => new Date(t * 1000).toISOString().slice(0, 10);

function chart() {
  const made = [], add = (kind) => (o) => { const s = { kind, o, setData(d) { s.d = d; } }; made.push(s); return s; };
  return { made, addLineSeries: add('line'), addHistogramSeries: add('bars') };
}
function window_(id, bars) {
  const c = chart(), v = { textContent: '', parentNode: { insertBefore() {} } }, out = [];
  const pts = S.draw({ c, d: bars, o: { id }, head: { querySelector: (q) => (q === '.osc-v' ? v : null) }, out, sym: 'SPY', tf: '1d' });
  return { made: c.made, text: v.textContent, pts, out };
}
const weeks = [], deliver = [], receive = [];
for (let i = 0; i < 260; i++) { weeks.push(iso(day('2020-01-01') + i * 7 * DAY)); deliver.push(50000 + i * 100); receive.push(60000 + i * 100); }
const months = []; for (let y = 2018; y < 2025; y++) for (let m = 1; m <= 12; m++) months.push(y + '-' + String(m).padStart(2, '0'));

test('every window of the box exists in the engine, once, and is drawn by this file', () => {
  const inBox = S.groups.flatMap((g) => g[1]);
  assert.strictEqual(new Set(inBox).size, inBox.length);
  for (const id of S.ids) {
    assert.ok(inBox.includes(id), id);
    assert.strictEqual(eng.split('{id:"' + id + '"').length, 2, id);
    assert.ok(new RegExp('\\{id:"' + id + '",n:"[^"]+",on:0,cat:"S&P 500",k:"spxb"').test(eng), id);
    const f = S.def(id);
    assert.ok(f.what && f.src && f.every && f.need.length && Math.abs(f.bad) === 1, id);
    if (!f.lite) assert.ok(S.record[id] && ['none', 'hint', 'held', 'short'].includes(S.record[id].v), id);
    else assert.deepStrictEqual(f.need, ['dr', 'dg.' + id], id);      // its record comes with the day's summary
  }
  for (const id of inBox.filter((x) => !S.ids.includes(x))) assert.ok(eng.includes('{id:"' + id + '"'), id + ' was already on the chart');
  for (const id of ['xeps', 'spccc', 'spfci', 'spfail']) assert.ok(inBox.includes(id));     // the ones he named
});

test('Treasury fails: two lines in billions, both sides, judged together', () => {
  S._set({ df: { weeks, cols: { 'treasury.deliver': deliver, 'treasury.receive': receive } } });
  const o = S.data('spfail');
  assert.strictEqual(o.now, 75.9); assert.strictEqual(o.now2, 85.9);
  assert.strictEqual(o.ago, 70.6);
  assert.ok(o.place > 99);
  const w = window_('spfail', weeks.map((x) => ({ time: day(x) + 8 * DAY, close: 1 })));
  assert.strictEqual(w.made.length, 2);
  assert.strictEqual(w.out.length, 2);
  assert.match(w.text, /to deliver \$76bn, to receive \$86bn/);
  assert.match(w.text, /no warning edge/);
});

test('a bar never shows a reading of a later day, and a month counts from its last day', () => {
  assert.deepStrictEqual(S.mapBars([{ time: 0 }, { time: DAY }, { time: 2 * DAY }], [0, DAY, 2 * DAY]), [0, 1, 2]);
  assert.deepStrictEqual(S.mapBars([{ time: DAY + 3600 }, { time: DAY + 7200 }], [0, DAY]), [0, 0]);
  const net = months.map((m, i) => i);
  S._set({ eg: { months, fields: { rev_net: net, margin: net, beat: net, ey: net.map(() => 4), erp: net }, sectors: {} } });
  const o = S.data('sprev');
  assert.strictEqual(iso(o.t[0]), '2018-01-31'); assert.strictEqual(iso(o.t[1]), '2018-02-28');
  const w = window_('sprev', [{ time: day('2018-02-20'), close: 1 }, { time: day('2018-02-28'), close: 1 }, { time: day('2018-03-01'), close: 1 }]);
  assert.deepStrictEqual(w.pts.map((p) => p.value), [0, 1, 1]);
});

test('a place in history uses only what was known by then, and the stressed fifth turns red', () => {
  const t = [], v = []; for (let i = 0; i < 1500; i++) { t.push(i * DAY); v.push(i % 100); }
  const p = S.places({ t, v }, 1), cut = S.places({ t: t.slice(0, 1200), v: v.slice(0, 1200) }, 1);
  assert.deepStrictEqual(p.slice(1100, 1200), cut.slice(1100, 1200));
  assert.ok(Number.isNaN(p[1000]) && p[1199] > 98 && p[1200] < 2);
  assert.ok(S.places({ t, v }, -1)[1200] > 98);
  S._set({ VIXCLS: t.map((x, i) => [day('2015-01-01') + x, v[i]]) });
  const w = window_('spvix', t.map((x) => ({ time: day('2015-01-01') + x, close: 1 }))), L2 = w.made[w.made.length - 1];
  assert.notStrictEqual(L2.d[1199].color, L2.d[1200].color);
});

const COLS = ['day', 'n', 'cov', 'mv', 'ni', 'rev', 'div', 'bb', 'eq', 'fcfx', 'capx', 'ebitdax', 'pe', 'ps', 'pb', 'pfcfx', 'evx', 'pemed', 'dy', 'by', 'nm', 'omx', 'gmx', 'fcfmx', 'roe', 'ndx', 'icx', 'loss', 'rec', 'recn', 'top10'];
const LCOLS = ['day', 'n', 'a200', 'n200', 'a50', 'n50', 'a20', 'gc', 'kn', 'ath', 'atl', 'near', 'dn20', 'up1y', 'n1y', 'med', 'u200', 'un200', 'unh', 'unl', 'un1y'];

test('the index as one company: totals are weighed by their growth, thin first months are left out', () => {
  const rows = [];
  for (let i = 0; i < 300; i++) { const v = {}; COLS.forEach((c) => { v[c] = 10; }); Object.assign(v, { n: 500, cov: i < 5 ? 200 : 490, ni: 1e6 * Math.pow(1.002, i), bb: 6e5, div: 5e5, recn: 400, rec: 100 }); rows.push(COLS.map((c) => (c === 'day' ? iso(day('2010-01-01') + i * 7 * DAY) : v[c]))); }
  const sh = []; for (let i = 0; i < 60; i++) sh.push(['20' + (20 + Math.floor(i / 12)) + '-' + String(i % 12 + 1).padStart(2, '0'), 5000, i < 56 ? 200 : null, i < 56 ? 75 : null, 38]);
  S._set({ mo: { cols: COLS, rows, shiller: sh } });
  const o = S.data('spni');
  assert.strictEqual(iso(o.first), iso(day('2010-01-01') + 5 * 7 * DAY));
  assert.ok(Math.abs(o.grow - (Math.pow(1.002, 53) - 1) * 100) < 1, String(o.grow));     // a year ago: the last week on or before that day
  assert.match(S.reads('spni'), /^\$1,8\d\dbn$/);
  assert.match(S.cardHtml('spni'), /Growth (higher|lower) than/);
  assert.strictEqual(S.reads('spbb'), 'buybacks $600bn, dividends $500bn');
  assert.strictEqual(S.data('sprec').now, 25);
  assert.strictEqual(S.data('spcape').now, 38);
  assert.strictEqual(S.data('sppe').now, 25);                                           // the newest months have no earnings yet: the last ones out are used
  assert.strictEqual(S.data('spdy').now, 1.5);
});

test('how many stocks: counts with their share, above and below add up', () => {
  const rows = []; for (let i = 0; i < 30; i++) rows.push([iso(day('2020-01-01') + i * DAY), 503, 300, 500, 250, 503, 0, 280, 490, 49, i === 29 ? 1 : 0, 98, 100, 260, 500, -8.5, 2000, 4000, 150, 90, 4000]);
  S._set({ lv: { cols: LCOLS, rows } });
  assert.strictEqual(S.reads('spab'), 'above 300, below 200');
  assert.strictEqual(S.reads('spath'), '49 stocks (10.0%)');
  assert.strictEqual(S.reads('spatl'), '1 stock (0.2%)');
  assert.strictEqual(S.reads('spus'), '2,000 stocks (50%)');
  assert.strictEqual(S.reads('spush'), 'new highs 150, new lows 90');
});

test('the list and the cards print plain words only', () => {
  const list = S.menuHtml();
  for (const g of S.groups) assert.ok(list.includes(g[0].replace('&', '&amp;')), g[0]);
  for (const id of S.ids.concat('xeps')) {
    const c = S.cardHtml(id) + S.tip(id);
    assert.ok(!/undefined|NaN|null/.test(c), id);
    assert.ok(c.includes('Source: '), id);
  }
  assert.ok(S.cardHtml('spres').includes('too short to judge'));
  assert.ok(!/—/.test(read('jh-chart-spx.js')));
});

test('a history that cannot be read says so instead of drawing something else', () => {
  assert.strictEqual(window_('spfsi', [{ time: 0, close: 1 }]).pts, null);
  assert.strictEqual(window_('spfsi', [{ time: 0, close: 1 }]).text, 'loading…');
});

test('the chart loads the box, the Indicators list opens it, and the edit is the newest engine ledger layer', () => {
  assert.match(read('jh-chart-ai-desk.js'), /s\.src = "\/jh-chart-spx\.js\?v=\d+"/);
  assert.ok(eng.includes('data-spx-box'));
  assert.strictEqual(sha(ledger.peelIndReview(eng, 'jh-chart-engine.js')), L.after);
  assert.strictEqual(sha(ledger.peelSpxBox(eng, 'jh-chart-engine.js')), L.before);
});

// Khalid, Dec 31 2026 00:33 UTC: "Now add color tag to sp500 with ref tagged indicators moved to top"
test('color tags: red tagged ones stand on top of the drop box, then yellow, green, orange, and each goes back when its tag is off', () => {
  const vm = require('node:vm'), store = {}, nodes = {}, heard = {};
  const el = () => { const n = { style: {}, kids: {}, setAttribute() {}, appendChild() {}, insertBefore() {}, addEventListener(k, f) { n['on_' + k] = f; }, classList: { s: new Set(), add(x) { this.s.add(x); }, remove(x) { this.s.delete(x); }, contains(x) { return this.s.has(x); } },
    querySelector(q) { return n.id === 'jhsp-menu' && /^(input|\.body)$/.test(q) ? (n.kids[q] = n.kids[q] || el()) : null; }, querySelectorAll() { return []; }, getBoundingClientRect() { return { left: 0, bottom: 0 }; }, contains() { return true; } }; return n; };
  const bar = el(); nodes.tfbar = bar; bar.appendChild = (n) => { nodes[n.id] = n; };
  const doc = { readyState: 'loading', hidden: false, head: el(), body: el(), documentElement: el(), addEventListener(k, f) { (heard[k] = heard[k] || []).push(f); }, getElementById: (i) => nodes[i] || null, createElement: el, querySelector: () => null };
  doc.body.appendChild = (n) => { nodes[n.id] = n; };
  const win = { document: doc, innerWidth: 400, innerHeight: 800, addEventListener() {}, localStorage: { getItem: (k) => store[k] ?? null, setItem: (k, v) => { store[k] = String(v); } }, jhIndicatorOn: () => false };
  const run = (f) => vm.runInNewContext(read(f), { window: win, setInterval() {}, setTimeout() {}, clearTimeout() {}, fetch: () => new Promise(() => {}), Promise, Date, JSON, Math, console });
  run('jh-chart-spx.js'); heard.DOMContentLoaded.forEach((f) => f());
  const html = () => { win.JHSpx.open(); return nodes['jhsp-menu'].kids['.body'].innerHTML; };
  const rows = (h) => [...h.matchAll(/data-row='([^']+)'/g)].map((x) => x[1]), groups = (h) => [...h.matchAll(/data-group='([^']+)'/g)].map((x) => x[1]);
  assert.ok(!html().includes('data-ktag'), 'without the tags file the box still opens');
  run('jh-chart-khalid-tags.js');
  const all = win.JHSpx.groups.flatMap((g) => g[1]), T = win.JHKhalidTags, plain = html();
  assert.deepEqual(rows(plain), [...all]);
  assert.strictEqual((plain.match(/data-ktag=/g) || []).length, all.length, 'every row has its tag button');
  assert.ok(!plain.includes('Your color tags'));
  T.set('kh-three', 'red'); T.set('spcape', 'yellow'); T.set('spab', 'orange'); T.set('xeps', 'green'); T.set('spccc', 'red'); T.set('spfail', 'red');
  const h = html();
  assert.deepEqual(rows(h).slice(0, 5), ['spfail', 'spccc', 'spcape', 'xeps', 'spab']);            // the Khalid menu's own tag stays in the Khalid menu
  assert.deepEqual(rows(h).slice().sort(), [...all].sort(), 'none twice, none lost');
  assert.ok(h.indexOf('Your color tags') < h.indexOf('data-group') && /#ff2d2d/.test(h));
  assert.deepEqual(groups(h), groups(plain).filter((g) => g !== 'US Treasury fails'));             // its only indicator stands on top
  ['spcape', 'spab', 'xeps', 'spccc', 'spfail'].forEach((id) => T.set(id, ''));
  assert.deepEqual(rows(html()), [...all]);
  assert.deepEqual(T.list().map((x) => x.id), ['kh-three']);
});

/* the professionals' direction gauges (Dec 31 2026): a day's summary for the list, one file a gauge for its window */
const Q = (a, b, v) => ({ v, q: { '1m': [a, b, .1, .1, 1.5, 1, 9, 'none'], '3m': [a, b, .1, .1, 4, 3, 9, v], '6m': [a, b, .1, .1, 8.8, 6.2, 9, 'none'], '12m': [a, b, .1, .1, 15, 13, 9, 'none'], fall: [69.4, 68.8, .01, .05, 45.8, 21.4, 5, 'none'] } });
const D0 = 14000, G = Array.from({ length: 2000 }, () => 1), V = Array.from({ length: 2001 }, (_, i) => i / 10);
const DR = { best: ['spsemi', 'spab5'], tried: 560, hold: [6.8, 13.7], beat: ['spcuts'], gauges: { spsemi: { t: D0 + 2000, v: 200, a: 163.5, f: D0, n: 2001, up: 1, h: 99.9 }, spoil: { t: D0 + 2000, v: 200, a: 163.5, f: D0, n: 2001, up: -1, h: .1 }, spads: { t: D0, v: 1, f: D0, up: 1, h: 50, r: 1 } },
  score: { spsemi: { ...Q(54, 55, 'held'), c: [5.3, 13.2] }, spoil: Q(58, 58, 'held'), spab5: Q(52, 46, 'held'), spads: Q(60, 54, 'none'), spcape: Q(50, 48, 'none') } };

test('the best tested stand first, each only once, and the list reads the summary alone', () => {
  S._set({ dr: DR });
  const g = S.shown();
  assert.strictEqual(g[0][0], 'Best tested for direction');
  assert.deepStrictEqual(g[0][1], ['spsemi', 'spab5']);
  const all = g.flatMap((x) => x[1]);
  assert.strictEqual(new Set(all).size, all.length);
  assert.strictEqual(all.length, S.groups.flatMap((x) => x[1]).length);
  const h = S.menuHtml(), row = (id) => h.slice(h.indexOf("data-row='" + id + "'"), h.indexOf('</button>', h.indexOf("data-row='" + id + "'")));
  assert.ok(h.indexOf('Best tested for direction') < h.indexOf('Company profits'));
  assert.match(row('spsemi'), /class='v cool'>200%/);                       // hopeful side: green
  assert.match(row('spoil'), /class='v hot'>200%/);                         // a high oil price is the cautious side: red
  assert.match(row('spsemi'), /6 months 54 \/ 55, falls 69 \/ 69/);
  assert.match(h, /560 questions, 3 held up/);
  assert.match(h, /only 1 of them \(Central banks cutting less raising\), and averaging them all called direction no better/);
});

test('a gauge window draws its own file and says how it did on past moves', () => {
  S._set({ dr: DR, 'dg.spsemi': { d: D0, g: G, v: V }, 'dg.spoil': { d: D0, g: G, v: V } });
  const a = S.data('spsemi'), b = S.glance('spsemi');
  assert.strictEqual(a.now, b.now); assert.strictEqual(a.last, b.last); assert.strictEqual(a.first, b.first); assert.strictEqual(a.ago, b.ago);
  assert.ok(a.place < 1 && S.data('spoil').place > 99);
  const w = window_('spsemi', [0, 1, 1999, 2000].map((i) => ({ time: (D0 + i) * DAY, close: 1 })));
  assert.deepStrictEqual(w.pts.map((p) => p.value), [0, 199.8, 199.9, 200]);
  assert.match(w.text, /right order 6 months 54 \/ 55, falls 69 \/ 69 of 100, held up in both periods, luck not ruled out/);
  const c = S.cardHtml('spsemi');
  assert.match(c, /S&amp;P 500 12 months ahead<\/td><td>54<\/td><td>55/);
  assert.match(c, /\+8\.8% on average in the six months after its most hopeful fifth of readings, usual \+6\.2%/);
  assert.match(c, /fell 10% or more 46% of the time, usual 21%/);
  assert.match(c, /earned 13\.2% a year since 2011 and 5\.3% before, simply holding 13\.7% and 6\.8%/);
  assert.match(S.cardHtml('spads'), /redraws the past, so the score may flatter it/);
  assert.match(S.cardHtml('spcape'), /S&amp;P 500 1 month ahead/);           // the earlier ones carry their direction record too
});

test('what is weighed can be another line than what is drawn', () => {
  const j = V.map((x, i) => (i === 2000 ? -5 : x));
  S._set({ dr: DR, 'dg.spthr': { d: D0, g: G, v: V, j } });
  const o = S.data('spthr');
  assert.strictEqual(o.now, 200);
  assert.ok(o.place > 99);
});

test('without the summary the box still opens, in its usual order', () => {
  S._set({}); delete require.cache[require.resolve('../jh-chart-spx.js')];
  const F = require('../jh-chart-spx.js');
  assert.strictEqual(F.shown()[0][0], 'Company profits');
  assert.match(F.menuHtml(), /none of these reliably calls/);
});
