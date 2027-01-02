'use strict';
// Money market fund flows on top of inflows-outflows.html (jh-money-funds.js; Khalid, 2026-12-30: "In this engine you should also add inflows and
// outflows in and out of the money market fund"). The small documents here are made up, shaped like the engine's; they are shown nowhere.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const K = require('../jh-money-funds.js');

const step = (m, k) => { let y = +m.slice(0, 4), q = +m.slice(5, 7) - 1 + k; return (y + Math.floor(q / 12)) + '-' + String((q % 12 + 12) % 12 + 1).padStart(2, '0'); };
const cols = { w: ['d', 'all', 'government', 'prime', 'tax_exempt', 'retail', 'institutional', 'assets', 'measure', 'spx'], m: ['m', 'all', 'government', 'prime', 'tax_exempt', 'retail', 'institutional', 'a_all', 'a_government', 'a_prime', 'a_tax_exempt', 'a_retail', 'a_institutional', 'est', 'measure', 'spx'], q: ['q', 'all', 'government', 'prime', 'tax_exempt', 'assets', 'measure', 'whole'], y: ['y', 'all', 'assets', 'new', 'interest', 'months', 'new_months'] };
const m = []; for (let x = '1995-01', i = 0; x <= '2026-11'; x = step(x, 1), i++) { const f = x >= '2010-12', in_ = x <= '2021-01'; m.push([x, f ? 2 : 1, f ? 1 : null, f ? 0.6 : null, f ? 0.4 : null, 0.5, in_ ? 0.5 : null, (f ? 1500 : 1000) + i, f ? 1000 + i : null, f ? 400 : null, f ? 100 : null, 400 + i, in_ ? 600 : null, f ? 7 : null, f ? 'flow' : 'assets', 500 + i]); }
const H = { cols, m, w: [['2016-10-03', -5, null, null, null, -2, -3, 2600, 'assets', 2100], ['2016-10-07', 4, 3, 0, 1, null, null, null, 'flow', 2110], ['2026-12-23', 13.4, 2.5, 6, 4.9, 28.8, -15.4, 8081, 'assets', 7378]],
  q: [['2010-Q4', 9, null, null, null, 1499, 'flow', true], ['2026-Q3', 6, 3, 1.8, 1.2, 1880, 'flow', true], ['2026-Q4', 4, 2, 1.2, 0.8, 1882, 'flow', false]], y: [['2025', 24, 1870, 15, 8, 12, null], ['2026', 22, 1882, 1.75, null, 11, 10]] };
const row = (id, name, o) => ({ id, name, unit: '$B', w1: 1, w4: 4, w13: 13, m1: 1, m3: 3, m12: 12, level: 900, year: 6.1, ...o });
const D = { board: { week: '2026-12-23', month: '2026-11', rows: [row('spx', 'S&P 500', { unit: '%', level: 7378.4, w1: 5.8 }), row('all', 'All money market funds', { w1: 13.45, m12: 496, level: 8081 }), row('retail', 'Retail funds', { w1: 28.84 }), row('institutional', 'Institutional funds', { w1: -15.39, m1: null, m3: null, m12: null, year: null })] },
  new_money: { m: '2026-10', all: { month: 16.8, before: -49, ytd: 1.754, ytd_before: 432.1 } }, filed: { month: '2026-11', funds: 298, silent: 14, est: 7.4, check: { quarters: 63, gap: 7.1 } },
  yearly: [['2025', 942, 8180, 672, 229, 12, null], ['2026', 374, 8550, 1.75, null, 11, 10]],
  test: { holds: false, spans: [{ n: 12, now: 6.2, periods: [{ label: '1996 to 2010', today: 0, groups: [{ after: 11.8, fall: 8 }, { after: 8.8, fall: 33 }, { after: -1.9, fall: 65 }] }, { label: '2011 to today', today: 1, groups: [{ after: 9.2, fall: 31 }, { after: 10.4, fall: 35 }, { after: 19.4, fall: 37 }] }] }] },
  spikes: { in: [{ m: '2020-03', flow: 707.9, pct: 17.5, measure: 'flow', spx: -12.5, after: 53.7 }], out: [{ m: '2010-04', flow: -137.2, pct: -4.5, measure: 'assets', spx: 1.5, after: 14.9 }] }, sources: [{ name: 'SEC', what: 'filings', url: 'https://www.sec.gov/' }] };
const text = (h) => h.replace(/<br>/g, ' ').replace(/<[^>]+>/g, ' ').replace(/&amp;/g, '&').replace(/\s+/g, ' ');

test('the panel is added by the page builder, first on the page, and nothing of the page is taken away', () => {
  const page = read('inflows-outflows.html'), make = read('scripts/build_workspaces.py');
  assert.match(page, /<script src="\/jh-money-funds\.js/);
  assert.match(page, /JH_WS\.boot\('flows'\);\n    try \{ if \(window\.JHMoneyFunds\) JHMoneyFunds\.mount\(window\); \}/);
  assert.match(make, /"flows": \('<script src="\/jh-money-funds\.js/);
  assert.match(page, /id="macro-modal"/);
  assert.match(page, /href="\/institutional-money\.html\?tab=flows">ETF inflows and outflows</);
  assert.match(read('jh-money-funds.js').split('\n')[0], /jh-reskin-skip/);
  assert.match(read('jh-money-funds.js'), /main\.insertBefore\(host, main\.firstChild\)/);
});

test('the first words say which way the money went, how much and up to which day', () => {
  const t = text(K.top(D));
  assert.match(t, /\+\$13\.45B Money is coming in, in the week to Dec 23, 2026/);
  assert.match(t, /Retail investors put in \$28\.84B, institutions took out \$15\.39B\. The funds hold \$8\.08T\./);
  assert.match(t, /New money only, without interest: \+\$1\.8B from January to October 2026, against \+\$432B in the same months of 2025\. So the growth of 2026 is mostly interest that holders left in the funds/);
  assert.match(t, /ETF inflows and outflows/);
  const out = JSON.parse(JSON.stringify(D)); out.board.rows[1].w1 = -20; out.board.rows[2].w1 = -5; out.board.rows[3].w1 = -15;
  assert.match(text(K.top(out)), /−\$20\.00B Money is going out.*Both sides took money out: retail investors \$5\.00B, institutions \$15\.00B/);
});

test('the S&P 500 tops the table, and a figure nobody publishes is a dash', () => {
  const h = K.board(D), rows = [...h.matchAll(/<tr(?: class="sp")?><th>([^<]+)<\/th>/g)].map((x) => x[1]);
  assert.equal(rows[0], 'S&amp;P 500');
  assert.equal(rows[1], 'All money market funds');
  assert.equal((h.split('Institutional funds')[1].match(/>–</g) || []).length, 4);
  assert.match(text(h), /change in what the funds hold, mostly flows, some interest/);
});

test('bars: weeks, months, quarters and years say what they measure, and a running one says so', () => {
  const w = K.points(H, D, 'w', 'all'); assert.deepEqual(w.map((p) => p.what), ['assets', 'flow', 'assets']);
  assert.equal(K.points(H, D, 'w', 'retail')[1].v, null);
  const mo = K.points(H, D, 'm', 'government'); assert.equal(mo.find((p) => p.t.startsWith('2009-05')).v, null); assert.equal(mo[mo.length - 1].v, 1);
  const q = K.points(H, D, 'q', 'prime'); assert.equal(q[0].v, null, 'one filed month of three is no quarter');
  assert.ok(Math.abs(q[1].v - 1.8) < 1e-9); assert.ok(q[2].part && Math.abs(q[2].v - 1.2) < 1e-9 && /so far/.test(q[2].name));
  const y = K.points(H, D, 'y', 'all'); assert.equal(y[1].n, 1.75); assert.equal(y[0].i, 8); assert.ok(y[1].part);
  assert.equal(K.points(H, D, 'y', 'institutional')[1].v, null);
  assert.equal(K.cut(K.points(H, D, 'm', 'all'), '1996')[0].t, '1996-01-31');
});

test('the change on a year never crosses the join of the two counts', () => {
  const y = K.levels(H, 'all'), at = (x) => y.find((p) => p.t.startsWith(x)).y;
  assert.ok(at('2010-11') > 0); assert.equal(at('2010-12'), null); assert.equal(at('2011-06'), null); assert.ok(at('2011-12') > 0 && at('2011-12') < 2);
  assert.ok(K.levels(H, 'retail').find((p) => p.t.startsWith('2011-03')).y > 0);
});

test('what it meant for stocks is said plainly', () => {
  assert.match(K.verdict(D.test), /^Not a signal for stocks\. After a year of heavy inflows the S&P 500 did −1\.9% on average over the next year in 1996 to 2010, and \+19\.4% from 2011 to today\./);
  const t = text(K.study(D));
  assert.match(t, /fell 10% within the year/); assert.match(t, /Mar 2020 \+\$708B \+17\.5% −12\.5% \+53\.7%/); assert.match(t, /Apr 2010 \* −\$137B/);
  assert.match(t, /14 funds report no flows \(7\.4% of assets\)/);
});

test('GO and the menu of the Windows app open it', () => {
  assert.match(read('jh-chart-bbgo.js'), /id: "MMFL", n: "Money market fund inflows and outflows[^"]*", g: "Smart money & flows", href: "\/inflows-outflows\.html#jh-mmf"/);
  assert.match(read('desktop/registry.json'), /"page:\/inflows-outflows\.html#jh-mmf\|Money market fund inflows and outflows"/);
});

test('the ETF page opened by that name says so and shows the flows under its title', () => {
  const js = read('jh-institutional-money.js');
  assert.match(js, /if \(qs\.tab === "flows"\) flowsFirst\(win, doc\);/);
  const vm = require('node:vm'), src = js.match(/  function flowsFirst\(win, doc\) \{[\s\S]*?\n  \}\n/)[0];
  const box = { kids: [], insertBefore(n, at) { this.kids = this.kids.filter((x) => x !== n); this.kids.splice(at ? this.kids.indexOf(at) : this.kids.length, 0, n); }, querySelector: () => head };
  const node = (id) => ({ id, parentNode: box, get nextElementSibling() { return box.kids[box.kids.indexOf(this) + 1] || null; }, get nextSibling() { return this.nextElementSibling; } });
  const h1 = {}, head = Object.assign(node('head'), {}); Object.defineProperty(head, 'querySelector', { value: () => h1 }); Object.defineProperties(head, Object.getOwnPropertyDescriptors(node('head')));
  const find = node('im-find'), desk = node('s-desk'), card = node('jh-we'); box.kids = [head, card, find, desk];
  let again; const doc = { getElementById: (i) => ({ 's-desk': desk, 'im-find': find })[i] };
  vm.runInNewContext(src + ';flowsFirst(win, doc)', { win: { MutationObserver: function (f) { again = f; this.observe = () => {}; } }, doc });
  assert.deepEqual(box.kids.map((x) => x.id), ['head', 'im-find', 's-desk', 'jh-we']); assert.equal(h1.textContent, 'ETF inflows and outflows');
  box.insertBefore(card, find); again(); assert.deepEqual(box.kids.map((x) => x.id), ['head', 'im-find', 's-desk', 'jh-we']);
});
