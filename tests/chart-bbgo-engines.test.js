'use strict';
// Khalid, 2026-12-15: "add all my popular and useful and important engines such as repo, heatmaps, Leaders etc to
// bloomberg go i like it that design i feel like it organize them better". His starred and colour-tagged pages and the
// desktop app's menu are in GO, grouped, leaders first with the S&P 500 at the top.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const root = path.join(__dirname, '..');
const goSrc = fs.readFileSync(path.join(root, 'jh-chart-bbgo.js'), 'utf8');
const page = fs.readFileSync(path.join(root, 'bb-go.html'), 'utf8');

function load(withWorkspace) {
  const ov = { className: '', innerHTML: '', onclick: null };
  const ctx = {
    document: { readyState: 'complete', addEventListener() {}, getElementById(id) { return id === 'ws-overlay' ? ov : null; } },
    location: { search: '', href: '' },
    URLSearchParams,
  };
  ctx.window = ctx;
  if (withWorkspace) ctx.jhOpenWorkspace = function () {};
  vm.createContext(ctx);
  vm.runInContext(goSrc, ctx);
  return { go: ctx.jhBbGo, ctx, ov };
}

const NAMED = {
  LAUNCH: '/launcher.html',
  KHALID: '/khalid.html#bases', KHELD: '/khalid.html#bases/held', KBREAK: '/khalid.html#bases/breakout', KBASE: '/khalid.html#bases/base', KTEST: '/khalid.html#kb-test',
  FALLEN: '/fallen-giants.html', FALLSQ: '/fallen-giants.html#only=sq', FALLDB: '/fallen-giants.html#only=db1', FALLMA: '/fallen-giants.html#only=ma', FALLTST: '/fallen-giants.html#s-test',
  ETFF: '/institutional-money.html?tab=flows', FL: '/institutional-money.html?tab=flows', INOUT: '/inflows-outflows.html', MMFL: '/inflows-outflows.html#jh-mmf',
  EPSS: '/earnings-season.html', ESEC: '/earnings-season.html#s-sectors', REPO: '/repo.html', REPX: '/repo.html#s-like', REPH: '/repo.html#s-hist', REPT: '/repo.html#s-turns', LEAD: '/leaders.html', SPXD: '/sp500.html', HM: '/universe-heatmap.html',
  MYHM: '/my-heatmap.html', APMAP: '/asset-performance.html', SPMAP: '/market-map.html', ILMAP: '/industry-leaders-map.html', MOMAP: '/momentum-map.html', MFMAP: '/money-flow-map.html',
  SMFP: '/smart-money-footprints.html', LIQD: '/liquidity.html', PLMB: '/plumbing.html', CRSC: '/crisis-score.html',
  WBAR: '/barometers.html', YT: '/brain.html#yt-box', ALBD: '/alarm-board.html', TBUY: '/treasury-buyers.html', XDESK: '/x-desk.html#s-list', XPOST: '/x-desk.html#s-post', XMINE: '/x-desk.html#s-mine', FAMOUS: '/investor-styles.html', FAMBUY: '/investor-styles.html#s-orders', FAMMIX: '/investor-styles.html#s-mix', FAMTST: '/investor-styles.html#s-test', FEDBUY: '/fed-buying.html', FEDPLAN: '/fed-buying.html#s-plan', FEDHIST: '/fed-buying.html#s-hist', FEDPROG: '/fed-buying.html#s-prog', FEDREPO: '/fed-buying.html#s-repo', FEDRRP: '/fed-buying.html#s-rrp', FEDSWAP: '/fed-buying.html#s-swaps', PRED: '/ai.html#mai', MYAI: '/ai-progress.html', INDC: '/industry-cycle.html', UNEM: '/unemployment.html',
  WSCL: '/wyckoff-desk.html?tab=sc', RTAT: '/retail-flow.html', RTMAP: '/retail-flow.html#s-heat', RTCAP: '/retail-flow.html#s-capitulation', CARRY: '/carry-trade.html', SYSFL: '/systematic-flows.html', CTAPOS: '/systematic-flows.html#s-cta', VOLCTL: '/systematic-flows.html#s-vc', RISKPAR: '/systematic-flows.html#s-rp', FLOWCAL: '/systematic-flows.html#s-cal', CTAMAP: '/systematic-flows.html#s-heat', CYMAP: '/carry-trade.html#s-heat', SOMAHM: '/securities-held-outright.html#fh', BOFAHM: '/ice-bofa-indices.html#fh', CPRS: '/crypto-pressure.html', CPMAP: '/crypto-pressure.html#s-map', CFLO: '/crypto-pressure.html#s-boards', CPOS: '/crypto-positioning.html', CLEV: '/crypto-positioning.html#s-hist', UNWND: '/carry-trade.html#s-unwind', FORT: '/fortress.html', KATL: '/katlin.html', CRYP: '/crypto/',
  WCRV: '/world-curves.html', BTPB: '/world-curves.html#l=BTPBUND', EUCRV: '/world-curves.html#g=bund', CRYCV: '/world-curves.html#g=carry', WCINV: '/world-curves.html#l=WINV',
  SHDR: '/sharadar.html',
  AUCT: '/auctions.html', AUCX: '/auctions.html#s-crisis', AUCN: '/auctions.html#s-next', AUCI: '/auction-inputs.html',
  JOUR: '/trade-journal.html', JADD: '/trade-journal.html#add', JFILE: '/trade-journal.html#file', JCAL: '/trade-journal.html#s-cal', JSPX: '/trade-journal.html#s-spx', JHAB: '/trade-journal.html#s-habits', JDEC: '/journal.html',
  ONOFF: '/risk-on-off.html', RISKON: '/risk-on-off.html#s-votes',
  MCYC: '/market-cycle.html', MCTP: '/market-cycle.html#s-turns',
  QEND: '/flow-dates.html', OPEX: '/flow-dates.html#s-opt', MEND: '/flow-dates.html#s-pattern', PENS: '/flow-dates.html#s-plans', JPMC: '/flow-dates.html#s-hedge',
  EMFX: '/em-baskets.html', EMBD: '/em-baskets.html#s=EMUSD', FMFX: '/em-baskets.html#s=FMFX', FMBD: '/em-baskets.html#s=FMUSD',
  ALTB: '/alts-vs-btc.html', ALTBR: '/alts-vs-btc.html#s-hist', ALTMK: '/alts-vs-btc.html#s-markets', CEXV: '/alts-vs-btc.html#s-venues', DEXV: '/alts-vs-btc.html#s-dex',
  TRADES: '/best-trades.html', TRREC: '/best-trades.html#s-record',
  PICK: '/asset-picker.html', PICKS: '/asset-picker.html#s-stocks', PICKA: '/asset-picker.html#s-assets', REGM: '/asset-picker.html#s-regime', ETFSC: '/asset-picker.html#s-funds',
  RISKR: '/risk-reward.html', RRPK: '/risk-reward.html#s-picks', RRBD: '/risk-reward.html#s-board', RRMC: '/risk-reward.html#s-one', RROP: '/risk-reward.html#s-opt',
  CRYPTO: '/crypto-desk.html', CSTRAT: '/crypto-strategies.html', CPICK: '/crypto-strategies.html#s-picks', CMIX: '/crypto-strategies.html#s-mix', CDOM: '/crypto-dominance.html', ALTSN: '/crypto-dominance.html#s-alt', CMINE: '/crypto-miners.html', CXFER: '/crypto-miners.html#s-flow', CSCRN: '/crypto-screener.html', CFEES: '/crypto-fees.html', CPAY: '/crypto-fees.html#s-pay', CSEAS: '/crypto-seasons.html', HALVE: '/crypto-seasons.html#s-half', CCORR: '/crypto-together.html',
  COPT: '/crypto-options.html', CETF: '/crypto-funds.html', CTREAS: '/crypto-funds.html#s-comp', CFUND: '/crypto-funding.html', ETHER: '/ether-desk.html', CMOOD: '/crypto-mood.html', CODDS: '/crypto-mood.html#s-odds', CYIELD: '/crypto-yields.html', CHACK: '/crypto-yields.html#s-hacks',
  CCYC: '/crypto-cycle.html', CHOLD: '/crypto-holders.html', CWAVE: '/crypto-holders.html#s-waves', CCOST: '/crypto-holders.html#s-map', CNET: '/crypto-network.html',
  CWHALE: '/crypto-traders.html', CWIPE: '/crypto-traders.html#s-liq', CEXCH: '/crypto-exchanges.html', CRES: '/crypto-exchanges.html#s-hold', CCHAIN: '/crypto-chains.html', CTVL: '/crypto-chains.html#s-all', CSTOCK: '/crypto-stocks.html', CDCA: '/crypto-tools.html', CGAP: '/crypto-tools.html#s-gaps', CBUZZ: '/crypto-buzz.html', CDEV: '/crypto-buzz.html#s-dev',
  ETFSCR: '/fund-screener.html', ETFINC: '/fund-screener.html#income', INDSCR: '/indicator-screener.html', GOLDX: '/indicator-screener.html#golden',
  NFLOW: '/news-flow.html', NWATCH: '/news-flow.html#watchlist',
  MMAP: '/macro-maps.html', MMRATE: '/macro-maps.html#rate', CALW: '/market-calendar.html', CALE: '/market-calendar.html#earnings',
  CALD: '/market-calendar.html#dividends', CALI: '/market-calendar.html#listings',
  CGRAPH: '/compare-graphs.html', YCCOMP: '/compare-graphs.html#r-curves',
  NOWTHEN: '/compare-graphs.html#r-bulls',
  HOT: '/whats-hot.html', HOTIO: '/whats-hot.html#s-money', HOTSAY: '/whats-hot.html#s-talk',
  COPPR: '/copp-rule.html', SPXOV: '/copp-rule.html#s-options',
  ALARM: '/crisis-alarm.html', ALARMT: '/crisis-alarm.html#s-test', ALARMR: '/crisis-alarm.html#r2008',
  QEQT: '/qe-qt.html', QENEXT: '/qe-qt.html#s-next', QEPROG: '/qe-qt.html#s-prog', QTNEXT: '/qe-qt.html#s-qt',
  MONEY: '/money-markets.html', MONEYS: '/money-markets.html#s-spike', MONEYF: '/money-markets.html#s-funds', MONEYC: '/money-markets.html#s-cp', MONEYW: '/money-markets.html#s-world', MONEYT: '/money-markets.html#s-test',
  NEWORD: '/new-orders.html', ORDIND: '/new-orders.html#s-ind', ORDMAP: '/new-orders.html#s-world', ORDTIK: '/new-orders.html#s-his', ORDTST: '/new-orders.html#s-test',
  BSIGN: '/boom-signs.html', BSALL: '/boom-signs.html#s-all', METDEM: '/boom-signs.html#s-metals', ORDFR: '/boom-signs.html#s-series', BSTEST: '/boom-signs.html#s-test',
  LEADI: '/leading-indicators.html', LEADC: '/leading-indicators.html#s-clock', USLEI: '/leading-indicators.html#s-us', LEADT: '/leading-indicators.html#s-score',
  SEASON: '/season.html', SEAYR: '/season.html#s-year', SEATST: '/season.html#s-test',
  HIDE: '/where-to-hide.html', HIDETF: '/where-to-hide.html#s-etfs', HIDSTK: '/where-to-hide.html#s-stocks', HIDTST: '/where-to-hide.html#s-test', WAYS: '/ways-in.html', WSCAN: '/ways-in.html#s-scan', OPPF: '/opportunity-finder.html', OPPN: '/opportunity-finder.html#s-now', OPPM: '/opportunity-finder.html#s-methods',
  SARB: '/stat-arb.html', ZMAP: '/stat-arb.html#s-heat', EVDK: '/event-desk.html', MRGO: '/event-desk.html#s-deals', IDXA: '/event-desk.html#s-index',
  GEX: '/dealer-gamma.html', GEXL: '/dealer-gamma.html#s-board', VOLS: '/vol-desk.html', VIXT: '/vol-desk.html#s-curve', VSRF: '/vol-desk.html#s-surface', SKEW: '/vol-desk.html#s-skew', VRP: '/vol-desk.html#s-years',
  PORT: '/portfolio-engine.html', PORTS: '/portfolio-engine.html#s-scen', PORTW: '/portfolio-engine.html#s-sug', PORTT: '/portfolio-engine.html#s-test',
  PBLD: '/portfolio-builder.html', PBLT: '/portfolio-builder.html#s-test', PHDG: '/portfolio-builder.html#s-hedge', REBL: '/portfolio-builder.html#s-rebal',
  FMOD: '/factor-model.html', FCRWD: '/factor-model.html#s-crowd', HFCR: '/hf-crowding.html', HFSQ: '/hf-crowding.html#s-short', HFSMAP: '/hf-crowding.html#s-sectors'
};

test('his named engines are GO commands that open their pages', () => {
  const { go } = load(false);
  const by = {};
  go.catalog().forEach((f) => { by[f.id] = f; });
  Object.keys(NAMED).forEach((id) => {
    assert.ok(by[id], id + ' is a command');
    assert.equal(by[id].href, NAMED[id], id + ' opens ' + NAMED[id]);
  });
});

test('ETF inflows and outflows is found by those words in GO and has its own entry in the menu (Khalid 2026-12-30)', () => {
  const { go } = load(false);
  const etff = go.catalog().find((f) => f.id === 'ETFF');
  assert.match(etff.n, /^ETF inflows and outflows/);
  const menu = JSON.parse(fs.readFileSync(path.join(root, 'desktop/registry.json'), 'utf8')).sections.find((s) => s.items.includes('desk:instmoney'));
  assert.ok(menu.items.includes('page:/institutional-money.html?tab=flows|ETF inflows and outflows'));
  assert.ok(!menu.items.includes('desk:fl|Fund flows'), 'that desk opens the options page, so it may not be called fund flows');
});

test('ids are unique, every engine page exists, and every group has a place in the board order', () => {
  const { go } = load(false);
  const cat = go.catalog();
  const ids = cat.map((f) => f.id);
  assert.equal(new Set(ids).size, ids.length, 'no duplicate ids');
  assert.ok(cat.length >= 350, 'the engines were added: ' + cat.length);
  const order = go.groups();
  cat.forEach((f) => {
    assert.ok(order.indexOf(f.g) >= 0, f.id + ' group ' + f.g + ' is in the board order');
    if (!f.href) return;
    let file = f.href.split('#')[0].split('?')[0].replace(/^\//, '');
    if (file === '' || file.endsWith('/')) file += 'index.html';
    assert.ok(fs.existsSync(path.join(root, file)), f.id + ' page ' + f.href + ' exists');
  });
});

test('leaders come first, the S&P 500 tops them, and the heat maps come next', () => {
  const { go } = load(false);
  const order = go.groups();
  assert.equal(order[0], 'Leaders & strength');
  assert.equal(order[1], 'Heat maps');
  const leaders = go.catalog().filter((f) => f.g === 'Leaders & strength');
  assert.equal(leaders[0].id, 'SPXD');
  assert.equal(leaders[1].id, 'LEAD');
  const heat = go.catalog().filter((f) => f.g === 'Heat maps');
  assert.equal(heat[0].id, 'SPMAP', 'S&P 500 market map first among the maps');
  assert.equal(heat[1].id, 'MYHM', 'his own heat map right after it');
  const pop = go.popular();
  assert.deepEqual(Array.from(pop.slice(0, 4)), ['SPXD', 'LEAD', 'SPMAP', 'REPO']);
  pop.forEach((id) => assert.ok(go.catalog().some((f) => f.id === id), id));
});

test('new commands parse, and plain tickers still chart', () => {
  const { go } = load(false);
  assert.equal(go.parse('repo').fn, 'REPO');
  assert.equal(go.parse('LEAD <GO>').fn, 'LEAD');
  ['NVDA', 'META', 'SPY', 'GOLD', 'MSTR', 'MOMO', 'BOND', 'TAIL'].forEach((t) => {
    assert.equal(go.parse(t).fn, null, t + ' is still a ticker');
  });
});

test('on the chart a page command opens in the overlay; on the GO page it navigates', () => {
  const a = load(true);
  const r = a.go.run('REPO', 'SPY', {});
  assert.ok(r && r.ok);
  assert.match(a.ov.innerHTML, /\/repo\.html/);
  const b = load(false);
  b.go.run('LEAD', null, { page: true });
  assert.equal(b.ctx.location.href, '/leaders.html');
});

test('the GO page draws groups in order with a popular row, chips and a filter', () => {
  assert.match(page, /<h1>GO<\/h1>/, "the heading is just GO (Khalid 2026-12-16)");
  assert.doesNotMatch(page, /Bloomberg <GO>|Bloomberg yellow-key/, "no Bloomberg name on GO");
  assert.match(page, /jh-chart-bbgo\.js/);
  assert.match(page, /GO\.groups/);
  assert.match(page, /GO\.popular/);
  assert.match(page, /id="chips"/);
  assert.match(page, /q\.oninput = filter/);
  assert.match(page, /max-width:640px/);
  assert.doesNotMatch(page, /\[object Object\]|undefined%/);
});
