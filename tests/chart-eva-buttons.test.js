'use strict';
// Khalid, 2026-11-28: "1- yes add an eva button on the chart 2- your call just implement what you think is best
// 3- replace its flat 9% with the industry cost of capital now in the warehouse."
//   1. chart.html's bar: EVA and Cost of capital, right after Value (nothing renamed, moved or removed).
//   2. eva.html: where every beta came from, and the companies whose own beta was set aside (whole list, sortable both ways).
//   3. gf-value.html: each company's discount rate and the industry it was taken from.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const crypto = require('node:crypto');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const ENGINE = read('jh-chart-engine.js'), RAIL = read('jh-chart-tvrail.js'), HTML = read('chart.html');
const EVA = read('eva.html'), GFV = read('gf-value.html');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');

const NEW = [
  ['btn-eva', 'beva', 'eva', 'Ev', 'EVA', '/eva.html'],
  ['btn-coc', 'bcoc', 'costofcapital', 'CoC', 'Cost of capital', '/cost-of-capital.html'],
];

test('the chart bar has an EVA button and a Cost of capital button, right after Value, each once', () => {
  const ids = [...ENGINE.matchAll(/<button class='wsico wsdesk' id=(btn-[a-z0-9]+) /g)].map((m) => m[1]);
  assert.equal(new Set(ids).size, ids.length);
  const at = ids.indexOf('btn-val');
  assert.deepEqual(ids.slice(at, at + 4), ['btn-val', 'btn-eva', 'btn-coc', 'btn-cbond']);
  for (const [id, , , glyph, label] of NEW) {
    const m = new RegExp("<button class='wsico wsdesk' id=" + id + " title='([^']+)'><span class=g>([^<]+)</span><span class=l>([^<]+)</span></button>").exec(ENGINE);
    assert.ok(m, id);
    assert.equal(m[2], glyph);
    assert.equal(m[3], label);
    assert.ok(m[1].startsWith(label + ' · '), 'the name first, what it shows beside it');
    assert.equal(ENGINE.split('id=' + id + ' ').length, 2, id + ' once');
  }
  // every button that was on the bar is still there, in the order it had
  const before = [...ledger.peelEvaButtonsEngine(ENGINE, 'jh-chart-engine.js').matchAll(/<button class='wsico wsdesk' id=(btn-[a-z0-9]+) /g)].map((m) => m[1]);
  assert.equal(before.length, 44);
  const WORLD_DESKS = ['btn-gcyc', 'btn-grec', 'btn-tic', 'btn-port', 'btn-ptrd', 'btn-data', 'btn-geo', 'btn-bis', 'btn-euro', 'btn-gmac'];      // the ten world-map desks (2026-11-29, evening) stand after Global markets
  assert.deepEqual(ids.filter((x) => x !== 'btn-eva' && x !== 'btn-coc' && x !== 'btn-cot' && x !== 'btn-gm' && x !== 'btn-instm' && x !== 'btn-ftd' && x !== 'btn-brw' && x !== 'btn-twn' && x !== 'btn-smfp' && x !== 'btn-wsts' && x !== 'btn-kor' && x !== 'btn-indc' && x !== 'btn-unemp' && x !== 'btn-mfg' && !WORLD_DESKS.includes(x)), before);     // COT extremes came after (2026-11-28)
});

test('each opens its own page in the chart\'s workspace, and the pages exist', () => {
  for (const [id, v, key, , label, page] of NEW) {
    const click = `var ${v}=document.getElementById("${id}"); if(${v}) ${v}.onclick=function(){ if(window.jhOpenWorkspace) window.jhOpenWorkspace("${key}"); };`;
    assert.equal(ENGINE.split(click).length, 2, id);
    const entry = new RegExp('\\n      ' + key + ': \\["' + label + ' \\u00b7 [^"]+", "' + page.replace(/[.]/g, '\\.') + '"\\],\\n');
    assert.match(RAIL, entry, key);
    assert.equal(RAIL.split('\n      ' + key + ': [').length, 2, key + ' listed once');
    assert.ok(fs.existsSync(path.join(R, page.slice(1))), page);
  }
  // the entries stand right after Value's, which is as it was
  const lines = RAIL.split('\n');
  const at = lines.indexOf('      value: ["Value · every S&P 500 name, cheap against expensive", "/valuations.html"],');
  assert.ok(at > 0);
  assert.ok(lines[at + 1].startsWith('      eva: ['));
  assert.ok(lines[at + 2].startsWith('      costofcapital: ['));
});

test('a browser holding the old engine or rail fetches the new one, and the older marks are where they were', () => {
  const tags = HTML.match(/<script src="\/jh-chart-(?:engine|tvrail)\.js\?[^"]+"><\/script>/g);
  assert.equal(tags.length, 2);
  for (const t of tags) {
    assert.ok(t.includes('&tabs=20261126&hbf=20261127&eva=20261128&'), t.slice(0, 60));
    assert.ok(t.endsWith('&ldr=20261105"></script>'), 'older gates need this one last');
  }
  assert.equal(HTML.split('&eva=20261128').length, 3);
});

test('the byte ledger takes the two buttons back out: engine, rail and chart.html return to the files before them', () => {
  const e0 = ledger.peelEvaButtonsEngine(ENGINE, 'jh-chart-engine.js'), r0 = ledger.peelEvaButtonsRail(RAIL, 'jh-chart-tvrail.js'), h0 = ledger.peelEvaButtonsHtml(HTML, 'chart.html');
  assert.equal(sha(e0), 'cf9f5e3f7729da15bf61f29a7a9a0cb42f4c64470cfbde46cc900251362367d1');
  assert.equal(sha(r0), 'b53f905a672e1d53690d010220cfa44440b1deb773598e34c7aa37acaaa73dab');
  assert.equal(sha(h0), '5c35692e4e7233716156922f51356dc62f90642a356af7f3f4ba508fe9686397');
  assert.ok(!e0.includes('btn-eva') && !e0.includes('btn-coc') && !r0.includes('costofcapital') && !h0.includes('&eva='));
  // a file that is not the one after this change is handed back untouched
  assert.equal(ledger.peelEvaButtonsEngine(e0, 'jh-chart-engine.js'), e0);
  assert.equal(ledger.peelEvaButtonsRail(RAIL, 'jh-chart-engine.js'), RAIL);
  // peeled before every older peel: each Held by funds peel takes this layer off first, so every older gate still reads its own predecessor
  const helper = read('tests/helpers/chart-macro-line-preservation.cjs');
  for (const kind of ['Engine', 'Rail', 'Html']) assert.ok(helper.includes(`function peelHeldByFunds${kind}(raw,file){\n raw=peelEvaButtons${kind}(raw,file);\n`), kind);
  assert.equal(sha(ledger.peelHeldByFundsEngine(ENGINE, 'jh-chart-engine.js')), sha(ledger.peelHeldByFundsEngine(e0, 'jh-chart-engine.js')));
});

// ---------- eva.html ----------
function evaKit() {
  const from = EVA.indexOf('// ---------- betas taken from the industry'), to = EVA.indexOf('// ---------- end betas ----------');
  assert.ok(from > 0 && to > from);
  const pre = EVA.slice(EVA.indexOf('const esc='), EVA.indexOf('(async()=>{'));
  const c = {};
  vm.createContext(c);
  vm.runInContext(pre + '\n;this.betasHTML=betasHTML;this.betaRows=betaRows;this.BETA_COLS=BETA_COLS;this.BETA_SHORT=BETA_SHORT;', c);
  return c;
}
const ROW = (ticker, cap, own, used, from, industry, wacc, spread, sector = 'Energy') => ({ ticker, sector, market_cap_usd: cap, own, used, from, industry, wacc_pct: wacc, eva_spread_pct: spread });
const LIST = [
  ROW('XOM', 5.1e11, 0.175, 0.92, 'industry', 'Oil/Gas (Integrated)', 7.31, 4.2),
  ROW('LMT', 1.1e11, 0.095, 1.02, 'industry', 'Aerospace/Defense', 7.9, 12.5, 'Industrials'),
  ROW('NOC', 7.9e10, -0.112, 1.02, 'industry', 'Aerospace/Defense', 7.85, 3.1, 'Industrials'),
  ROW('SPCX', 3.0e10, null, 1.11, 'sector peers', null, 8.6, -2.0, 'Industrials'),
  ROW('ODD', 2.5e9, 5.6, 1.0, 'market', null, 8.4, null, null),
];
const many = (n) => Array.from({ length: n }, (_, i) => ROW('T' + String(i).padStart(3, '0'), (n - i) * 1e9, 0.01, 0.9, 'industry', 'Retail (General)', 7 + i / 100, i - 5));
const scope = (k, name, rows, n, extra = {}) => ({ k, name, n, b: { usable_from: 0.2, usable_to: 3, counts: { own: n - rows.length, industry: rows.filter((r) => r.from === 'industry').length, 'sector peers': rows.filter((r) => r.from === 'sector peers').length, market: rows.filter((r) => r.from === 'market').length }, n_replaced: rows.length, replaced: rows, ...extra } });
const tickers = (html) => [...html.matchAll(/<span class="tk">([A-Z0-9]+)</g)].map((m) => m[1]);

test('eva.html has a Betas taken from the industry section, reached from the row in the cost of capital box', () => {
  assert.ok(EVA.includes('<h2 id="betas-h">BETAS TAKEN FROM THE INDUSTRY '));
  assert.ok(EVA.includes('<div id="betas">'));
  assert.ok(EVA.includes('<div class="row" id="beta-rule" title="${esc(w.beta_rule||"").replace(/"/g,"&quot;")}"><span>Betas taken from the industry</span><b><a href="#betas-h"'));
  // the section sits after the sector breakdown and before the method note; nothing that was on the page was moved
  const order = ['id="regime"', 'id="kpis"', 'id="super"', 'id="topSpread"', 'id="topMom"', 'id="topMva"', 'id="bottom"', 'id="sectors"', 'id="betas"', 'id="methodology"', 'id="ts"'].map((x) => EVA.indexOf(x));
  assert.ok(order.every((x, i) => x > 0 && (i === 0 || x > order[i - 1])));
  assert.ok(EVA.includes('<div class="row" id="erp-source"><span>Premium read from</span>'), 'the premium row is as it was');
});

test('the section lists every company whose own beta was set aside: largest first, twelve shown, the whole list one click away', () => {
  const k = evaKit();
  const sc = [scope('market', 'Whole market', many(30), 1500)];
  const st = { scope: 'market', sort: { k: 'market_cap_usd', dir: -1 }, all: false };
  let h = k.betasHTML(sc, st, '2026-01-05');
  assert.equal(tickers(h).length, 12);
  assert.deepEqual(tickers(h).slice(0, 3), ['T000', 'T001', 'T002']);
  assert.ok(h.includes('>Show all 30</button>'));
  assert.ok(h.includes('<b style="color:var(--txt)">30 of 1500</b> companies · 30 from his industry table · 0 from sector peers in this run · 0 at 1.0 · a company\'s own beta is used when it lies between 0.2 and 3 · his table of 2026-01-05'));
  h = k.betasHTML(sc, { ...st, all: true }, '2026-01-05');
  assert.equal(tickers(h).length, 30);
  assert.ok(h.includes('>Show the 12 largest</button>'));
  // a short list has no button, and a document that lists fewer than it counted says so
  assert.ok(!k.betasHTML([scope('market', 'Whole market', LIST, 1500)], st).includes('data-beta-all'));
  assert.ok(k.betasHTML([scope('market', 'Whole market', many(20), 1500, { n_replaced: 450 })], st).includes('the document lists the 20 largest of 450'));
});

test('every column sorts both ways, and a company with no figure stays at the bottom either way', () => {
  const k = evaKit();
  const sc = [scope('market', 'Whole market', LIST, 1500)];
  const run = (key, dir) => tickers(k.betasHTML(sc, { scope: 'market', sort: { k: key, dir }, all: true }));
  assert.deepEqual(run('market_cap_usd', -1), ['XOM', 'LMT', 'NOC', 'SPCX', 'ODD']);
  assert.deepEqual(run('market_cap_usd', 1), ['ODD', 'SPCX', 'NOC', 'LMT', 'XOM']);
  assert.deepEqual(run('own', 1), ['NOC', 'LMT', 'XOM', 'ODD', 'SPCX']);      // SPCX has no beta of its own
  assert.deepEqual(run('own', -1), ['ODD', 'XOM', 'LMT', 'NOC', 'SPCX']);
  assert.deepEqual(run('ticker', 1), ['LMT', 'NOC', 'ODD', 'SPCX', 'XOM']);
  assert.deepEqual(run('ticker', -1), ['XOM', 'SPCX', 'ODD', 'NOC', 'LMT']);
  assert.deepEqual(run('eva_spread_pct', -1), ['LMT', 'XOM', 'NOC', 'SPCX', 'ODD']);
  assert.deepEqual(run('eva_spread_pct', 1), ['SPCX', 'NOC', 'XOM', 'LMT', 'ODD']);
  assert.deepEqual(run('industry', 1).slice(-2).sort(), ['ODD', 'SPCX']);       // the two he does not place
  for (const [key] of k.BETA_COLS) {
    const up = run(key, 1), down = run(key, -1);
    assert.equal(up.length, 5); assert.equal(down.length, 5);
    assert.deepEqual([...up].sort(), [...down].sort());
  }
  const h = k.betasHTML(sc, { scope: 'market', sort: { k: 'used', dir: 1 }, all: false });
  assert.equal((h.match(/data-beta-sort="/g) || []).length, k.BETA_COLS.length, 'every heading is a sort control');
  assert.ok(h.includes('data-beta-sort="used" aria-sort="ascending"') && h.includes('Beta used ▲'));
  assert.ok(h.includes('data-beta-sort="ticker" aria-sort="none"'));
});

test('each row says the beta the company had, the one used, where it was taken from and the industry he places it in', () => {
  const k = evaKit();
  const h = k.betasHTML([scope('market', 'Whole market', LIST, 1500)], { scope: 'market', sort: { k: 'market_cap_usd', dir: -1 }, all: true });
  const row = (t) => h.slice(h.indexOf('<span class="tk">' + t + '<'), h.indexOf('</tr>', h.indexOf('<span class="tk">' + t + '<')));
  assert.ok(row('XOM').includes('>0.175<') && row('XOM').includes('>0.920<') && row('XOM').includes('>his industry table<') && row('XOM').includes('>Oil/Gas (Integrated)<') && row('XOM').includes('>7.31%<') && row('XOM').includes('>+4.20pp<') && row('XOM').includes('$510.0B'));
  assert.ok(row('NOC').includes('>-0.112<'));
  assert.ok(row('SPCX').includes('>none<') && row('SPCX').includes('>sector peers in this run<') && row('SPCX').includes('not in his list'));
  assert.ok(row('ODD').includes('>5.600<') && row('ODD').includes('>the market (1.0)<') && row('ODD').includes('>—<'));
});

test('the whole market and the companies on the page are two views of one section; an older document is said to be older', () => {
  const k = evaKit();
  const sc = [scope('market', 'Whole market', LIST, 1500), scope('page', 'The companies on this page', LIST.slice(0, 1), 48)];
  const st = { scope: 'market', sort: { k: 'market_cap_usd', dir: -1 }, all: false };
  let h = k.betasHTML(sc, st);
  assert.ok(h.includes('data-beta-scope="market" aria-pressed="true"') && h.includes('>Whole market · 5 of 1500</button>'));
  assert.ok(h.includes('data-beta-scope="page" aria-pressed="false"') && h.includes('>The companies on this page · 1 of 48</button>'));
  assert.equal(tickers(h).length, 5);
  h = k.betasHTML(sc, { ...st, scope: 'page' });
  assert.deepEqual(tickers(h), ['XOM']);
  assert.ok(h.includes('data-beta-scope="page" aria-pressed="true"') && h.includes('<b style="color:var(--txt)">1 of 48</b>'));
  assert.ok(!k.betasHTML(sc.slice(0, 1), st).includes('data-beta-scope'), 'one view needs no switch');
  assert.ok(k.betasHTML([], st).includes('This document is from before the beta rule'));
  assert.ok(k.betasHTML([scope('market', 'Whole market', [], 1500)], st).includes("Every company's own beta was usable in this run."));
  // text from the document is escaped
  assert.ok(k.betasHTML([scope('market', 'Whole market', [ROW('X', 1e9, 0, 1, 'industry', '<img src=x>', 8, 1)], 10)], st).includes('&lt;img src=x&gt;'));
  // the page wires the three controls and starts largest first
  assert.ok(EVA.includes('const st={scope:scopes.length?scopes[0].k:null,sort:{k:"market_cap_usd",dir:-1},all:false};'));
  assert.ok(EVA.includes('ev.target.closest("[data-beta-scope],[data-beta-sort],[data-beta-all]")'));
});

test('on a narrow screen eva.html keeps to the width of the screen: each table scrolls inside its own card', () => {
  // (2026-11-28) the page was 244 px wider than a phone before this: three tables stuck out of their cards
  assert.ok(EVA.includes('@media(max-width:920px){.cardw,.super{overflow-x:auto;-webkit-overflow-scrolling:touch}.two>div{min-width:0}.regime .wacc{min-width:0}.regime .wacc .row{flex-wrap:wrap;gap:2px 12px}}'));
  assert.ok(EVA.includes('@media(max-width:920px){.two{grid-template-columns:1fr}.grid4{grid-template-columns:repeat(2,1fr)}.regime{grid-template-columns:1fr}.regime .wacc{text-align:left}}'), 'the rule that was there is as it was');
  assert.ok(EVA.includes('.cardw{background:var(--panel);border:1px solid var(--line);border-radius:7px;padding:4px 12px}'), 'on a wide screen the cards are untouched');
});

// ---------- gf-value.html ----------
function gfvKit() {
  const from = GFV.indexOf('function rowHTML(r){'), to = GFV.indexOf('(async()=>{', from);
  assert.ok(from > 0 && to > from);
  const c = {};
  vm.createContext(c);
  const helpers = GFV.slice(GFV.indexOf('const usd='), GFV.indexOf('const REGCLS='));                 // the page's own usd, pct, esc and rating classes
  vm.runInContext(helpers + GFV.slice(from, to) + '\n;this.rowHTML=rowHTML;this.tableHTML=tableHTML;this.discNote=discNote;', c);
  return c;
}
const GROW = (ticker, meta, industry) => ({ ticker, price: 100, gf_value: 120, margin_of_safety_pct: 16.7, rating: 'UNDERVALUED', dcf_fair_value: 130, evebit_fair_value: 110, graham_number: 90, lenses_used: ['dcf', 'evebit'], n_lenses: 2, dcf_meta: meta, industry });
const cell = (html, col) => new RegExp('<td[^>]*data-col="' + col + '"[^>]*>([^<]*)</td>').exec(html);

test('gf-value.html shows each company\'s discount rate and the industry it was taken from, beside the columns that were there', () => {
  const k = gfvKit();
  const head = k.tableHTML([GROW('AAPL', { wacc: 0.0931, discount_source: 'industry', industry: 'Computers/Peripherals' }, 'Computers/Peripherals')]);
  const ths = [...head.matchAll(/<th[^>]*>([^<]+)<\/th>/g)].map((m) => m[1]);
  assert.deepEqual(ths, ['Ticker', 'Price', 'GF Value', 'MoS', 'Rating', 'DCF', 'DCF rate', 'EV/EBIT', 'Graham', 'Lenses', 'Industry']);
  assert.deepEqual(ths.filter((x) => x !== 'DCF rate' && x !== 'Industry'), ['Ticker', 'Price', 'GF Value', 'MoS', 'Rating', 'DCF', 'EV/EBIT', 'Graham', 'Lenses'], 'the nine that were there, in their order');
  assert.equal((head.match(/<td/g) || []).length, 11);
  assert.ok(head.startsWith('<div class="gfv-scroll" style="overflow-x:auto"><table>') && head.endsWith('</table></div>'), 'eleven columns scroll in their own box on a narrow screen');
  assert.equal(cell(head, 'rate')[1], '9.31%');
  assert.equal(cell(head, 'industry')[1], 'Computers/Peripherals');
  assert.ok(head.includes("title=\"his table's cost of capital for Computers/Peripherals\""));
});

test('a company he does not place says so, a fixed rate says so, and a document from before the change still reads', () => {
  const k = gfvKit();
  const unplaced = k.rowHTML(GROW('SPCX', { wacc: 0.0696, discount_source: 'market', industry: null }, null));
  assert.equal(cell(unplaced, 'rate')[1], '6.96%');
  assert.equal(cell(unplaced, 'industry')[1], 'not placed · whole market');
  assert.ok(unplaced.includes('(he does not place this company)'));
  const fixed = k.rowHTML(GROW('X', { wacc: 0.09, discount_source: 'fixed', industry: null }, null));
  assert.equal(cell(fixed, 'rate')[1], '9.00%');
  assert.equal(cell(fixed, 'industry')[1], '—');
  assert.ok(fixed.includes('title="a fixed rate"'));
  const old = k.rowHTML(GROW('OLD', { wacc: 0.09, fcf_ttm: 1, growth_used: 0.05 }, undefined));       // the document before the change: a rate, no source
  assert.equal(cell(old, 'rate')[1], '9.00%');
  assert.equal(cell(old, 'industry')[1], '—');
  const none = k.rowHTML(GROW('NODCF', null, 'Banks (Regional)'));                                    // no DCF lens: no rate, the industry still shown
  assert.equal(cell(none, 'rate')[1], '—');
  assert.equal(cell(none, 'industry')[1], 'Banks (Regional)');
  const odd = k.rowHTML(GROW('Q', { wacc: 0.08, discount_source: 'industry', industry: 'A <b> & "C"' }, 'A <b> & "C"'));
  assert.equal(cell(odd, 'industry')[1], 'A &lt;b&gt; &amp; "C"', 'markup in a name is escaped');
  assert.ok(odd.includes('title="his table\'s cost of capital for A &lt;b&gt; &amp; &quot;C&quot;"'), 'and a quote cannot end the attribute');
});

test('the page says how the run discounted, and the method text names the rule', () => {
  assert.ok(GFV.includes('<p id="disc_note"'));
  assert.ok(GFV.indexOf('id="topcall"') < GFV.indexOf('id="disc_note"') && GFV.indexOf('id="disc_note"') < GFV.indexOf('<div class="tabs">'), 'said above the tabs, where it is seen whichever tab is open');
  assert.ok(GFV.includes("discounted at the cost of capital of the company's industry (<a href=\"/cost-of-capital.html\""));
  assert.ok(!GFV.includes('discounted at 9% WACC'));
  const k = gfvKit();
  assert.equal(k.discNote(null), 'Discount rate: a flat 9% for every company (the document is from before the change).');
  assert.equal(k.discNote({ counts: { industry: 432, market: 7 }, lowest: 0.0498, median: 0.0727, highest: 0.1066, industry_table_as_of: '2026-01-05' }),
    "Discount rates in this run: 4.98% to 10.66%, median 7.27% · 432 companies at their industry's cost of capital, 7 at the whole market's · his table of 2026-01-05. Each company's rate and industry are in the tables below.");
  // (2026-11-28, Khalid: "I trust your call ... Do whats best") financial companies at their industry's cost of equity
  assert.equal(k.discNote({ counts: { industry: 365, 'industry equity': 67, market: 7, fixed: 1 }, lowest: 0.0436, median: 0.0736, highest: 0.1066, industry_table_as_of: '2026-01-05' }),
    "Discount rates in this run: 4.36% to 10.66%, median 7.36% · 365 companies at their industry's cost of capital, 67 financial companies at their industry's cost of equity, 7 at the whole market's, 1 at the fixed 9% · his table of 2026-01-05. Each company's rate and industry are in the tables below.");
  assert.ok(GFV.includes('if(el) el.textContent=discNote(d.discounting);'));
  assert.ok(GFV.includes("a bank, insurer, broker, asset manager or financial service company at its industry's cost of equity, as he values them"));
});

test('a financial company shows the cost of equity it was discounted at, and says so without a pointer', () => {
  const k = gfvKit();
  const v = k.rowHTML(GROW('V', { wacc: 0.0827, discount_source: 'industry equity', industry: 'Financial Svcs. (Non-bank & Insurance)' }, 'Financial Svcs. (Non-bank & Insurance)'));
  assert.ok(/<td class="mono" data-col="rate" title="his table's cost of equity for Financial Svcs\. \(Non-bank &amp; Insurance\) \(a financial company is valued on its equity\)">8\.27% <span data-rate-kind="equity"[^>]*>equity<\/span><\/td>/.test(v), v);
  assert.equal(cell(v, 'industry')[1], 'Financial Svcs. (Non-bank &amp; Insurance)');
  const plain = k.rowHTML(GROW('MSFT', { wacc: 0.0934, discount_source: 'industry', industry: 'Software (System & Application)' }, 'Software (System & Application)'));
  assert.ok(!plain.includes('data-rate-kind') && cell(plain, 'rate')[1] === '9.34%', 'a company at its cost of capital carries no tag');
});

// ---------- the reader both engines share ----------
test('the two engines read his industries through the same code, and neither reads his site', () => {
  const a = read('aws/lambdas/justhodl-eva-spread/source/dam_industry.py'), b = read('aws/lambdas/justhodl-gf-value/source/dam_industry.py');
  assert.equal(a, b);
  assert.ok(a.includes('BENCH_KEY = "data/industry-benchmarks.json"') && a.includes('MAP_KEY = "damodaran/derived/company-industry-us.json.gz"'));
  assert.ok(!/urllib|requests|http/.test(a), 'the warehouse only');
});
