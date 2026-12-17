'use strict';
const test = require('node:test');
const assert = require('node:assert');
const B = require('../src/main/brief');

// Shapes copied from the engines' per-ticker documents (smart-money-footprints/t, institutions/t, fund-owners/t).
const SMART = {
  t: 'NVDA', n: 'NVIDIA Corporation', sec: 'Technology', ind: 'Semiconductors', score: -16.1, verdict: 'SELLING', as_of: '2026-12-10',
  legs: {
    tape: { s: -66, why: 'tape read -66 (strong distribution)', label: 'Tape accumulation', weight: 0.22 },
    nport: { s: 40, why: 'Funds: net bought', label: 'Mutual funds (N-PORT)', weight: 0.1 },
    marks: { s: -50, why: 'marks: DIST below', label: 'Campaign marks', weight: 0.1 },
  },
  buying: ['nport'], selling: ['marks', 'tape'],
  congress: [{ who: 'A Member', date: '11/09/2026', type: 'Purchase', amount: '$1,001 - $15,000' }, { who: 'A Member', date: '11/05/2026', type: 'Purchase', amount: '$1,001 - $15,000' }, { who: 'B Member', date: '10/30/2026', type: 'Sale', amount: '$15,001 - $50,000' }],
  short: { shares: 1, pct_float: 1.3, days_to_cover: 1.04 }, borrow: { fee: 0.28, rebate: 3.9, available: 1e6 },
  tape_detail: { score: -66, grade: 'E', label: 'STRONG DISTRIBUTION', acc_days: 5, dist_days: 15, date: '2026-12-10' },
};
const INST = { t: 'NVDA', period: '2026-09-30', summary: { holders: 6055, holders_before: 6028, new: 184, closed: 111, added: 2911, cut: 2322, net_usd: 15.1e9, pct_out: 68.2 } };
const FUNDS = { t: 'NVDA', period: { newest_report: '2026-07-31' }, summary: { funds: 2345, funds_b: 2221, net: 15.8e9, out: 28.1, new: 133, closed: 28, add: 835, cut: 1085 } };
const NOW = Date.parse('2026-12-12T15:00:00Z');
const CAL = { events: [
  { type: 'EARNINGS', ticker: 'MU', date: '2026-12-17', session: 'AMC', subtitle: 'Micron Technology · after the close' },
  { type: 'EARNINGS_ACTUAL', ticker: 'AVGO', date: '2026-12-09', subtitle: 'earnings reported · 1d reaction +2.0%', title: 'AVGO reported' },
  { type: 'EARNINGS', ticker: 'OLD', date: '2026-11-01', session: 'BMO' },
  { type: 'ECON', ticker: 'MU', date: '2026-12-13' },
] };

test('only plain stock and fund tickers get a brief', () => {
  assert.strictEqual(B.briefSymbol('NVDA'), 'NVDA');
  assert.strictEqual(B.briefSymbol('nasdaq:aapl'), 'AAPL');
  assert.strictEqual(B.briefSymbol('BRK.B'), 'BRK-B');
  for (const s of ['BTCUSDT', '^GSPC', 'GC=F', 'FRED:DGS10', 'EURUSD=X', '']) assert.strictEqual(B.briefSymbol(s), '', s);
});

test('every engine row reads what its document says', () => {
  const b = B.buildBrief('NVDA', { smart: SMART, inst: INST, funds: FUNDS }, CAL, NOW);
  assert.strictEqual(b.name, 'NVIDIA Corporation');
  assert.strictEqual(b.sector, 'Semiconductors');
  const row = (id) => b.rows.find(r => r.id === id);
  assert.deepStrictEqual(b.rows.map(r => r.id), ['smart', 'tape', 'inst', 'funds', 'short', 'congress']);
  assert.strictEqual(row('smart').value, 'Selling, score -16');
  assert.strictEqual(row('smart').tone, 'bad');
  assert.strictEqual(row('smart').sub, 'buying: Mutual funds (N-PORT) · selling: Campaign marks, Tape accumulation');
  assert.match(row('smart').tip, /strong distribution/);
  assert.strictEqual(row('smart').href, '/smart-money-footprints.html?t=NVDA');
  assert.strictEqual(row('tape').value, 'Strong distribution, grade E');
  assert.strictEqual(row('inst').title, '13F managers, Q3 2026');
  assert.strictEqual(row('inst').value, '6,055 hold it (+27)');
  assert.strictEqual(row('inst').sub, 'net bought $15.1B · 184 entered, 111 exited · 68% of shares');
  assert.strictEqual(row('inst').href, '/institutional-money.html?t=NVDA');
  assert.strictEqual(row('funds').value, '2,345 funds (+124)');
  assert.strictEqual(row('short').value, '1.3% of float · 1.0 days to cover');
  assert.strictEqual(row('short').sub, 'borrow fee 0.28%');
  assert.strictEqual(row('congress').value, '2 purchases, 1 sale');
  assert.match(row('congress').sub, /^latest 2026-11-09/);
});

test('a missing document leaves its rows out, nothing is filled in', () => {
  const b = B.buildBrief('XYZ', { smart: null, inst: INST, funds: null }, null, NOW);
  assert.deepStrictEqual(b.rows.map(r => r.id), ['inst']);
  assert.deepStrictEqual(B.buildBrief('XYZ', {}, null, NOW).rows, []);
  assert.strictEqual(B.smartRow({ legs: {} }, 'X'), null);
  assert.strictEqual(B.instRow({ summary: {} }, 'X'), null);
  assert.strictEqual(B.shortRow({ short: {} }, 'X'), null);
});

test('earnings: the next date, else the one just reported', () => {
  const mu = B.earningsRow(CAL, 'MU', NOW);
  assert.strictEqual(mu.date, '2026-12-17');
  assert.strictEqual(mu.session, 'after the close');
  assert.ok(!mu.reported);
  const av = B.earningsRow(CAL, 'AVGO', NOW);
  assert.strictEqual(av.reported, true);
  assert.match(av.sub, /reaction/);
  assert.strictEqual(B.earningsRow(CAL, 'NVDA', NOW), null);
  assert.strictEqual(B.earningsRow(null, 'MU', NOW), null);
});

test('money and quarters read plainly', () => {
  assert.strictEqual(B.money(15.1e9), '$15.1B');
  assert.strictEqual(B.money(-2.9e9), '-$2.9B');
  assert.strictEqual(B.money(450e6), '$450M');
  assert.strictEqual(B.quarterOf('2026-09-30'), 'Q3 2026');
  assert.strictEqual(B.quarterOf(''), '');
});

test('the brief fetches once per symbol, follows the newest symbol and rebuilds when the calendar arrives', async () => {
  const asked = [];
  const docs = { 'data/smart-money-footprints/t/NVDA.json': SMART, 'data/institutions/t/NVDA.json': INST, 'data/fund-owners/t/NVDA.json': FUNDS, 'data/institutions/t/MU.json': { ...INST, t: 'MU' } };
  let cal = null;
  const shown = [];
  const sb = new B.SymbolBrief({ fetchDoc: async (p) => { asked.push(p); await new Promise(r => setTimeout(r, 5)); return docs[p] || null; }, calendar: () => cal, onChange: (b) => shown.push(b), now: () => NOW });
  const b = await sb.show('NVDA');
  assert.strictEqual(b.rows.length, 6);
  assert.deepStrictEqual(asked.filter(p => p !== B.NEWS_DOC && p !== B.EIGHTK_DOC && p !== B.RR_DOC).length, 4);
  assert.strictEqual(asked.filter(p => p === B.RR_DOC).length, 1, 'risk versus reward board read once');
  assert.strictEqual(asked.filter(p => p === B.NEWS_DOC).length, 1, 'news list read once');
  assert.strictEqual(asked.filter(p => p === B.EIGHTK_DOC).length, 1, '8-K list read once');
  await sb.show('NVDA');
  assert.strictEqual(asked.length, 7, 'cached');
  // The user moves on before the first symbol has loaded: only the newest one is shown.
  const p1 = sb.show('AAPL'), p2 = sb.show('MU');
  assert.strictEqual(await p1, null);
  assert.strictEqual((await p2).symbol, 'MU');
  assert.strictEqual(sb.state().symbol, 'MU');
  cal = CAL;
  const r = sb.rebuild();
  assert.strictEqual(r.rows.find(x => x.id === 'earnings').date, '2026-12-17');
  assert.strictEqual(shown[shown.length - 1], r);
  // A symbol the engines don't read (and with no market list) clears the brief.
  await sb.show('BTCUSDT');
  assert.strictEqual(sb.state(), null);
  assert.strictEqual(shown[shown.length - 1], null);
});

// Shapes copied from data/smart-money-footprints/assets.json and t/<ETF>.json.
const ASSETS = {
  as_of: '2026-12-10',
  leg_labels: { market: { positioning: 'Futures positioning (CFTC)', flows: 'ETF inflows and outflows', tape: 'Tape accumulation of its ETFs', inst13f: '13F managers in its ETFs' } },
  markets: [
    { id: 'gold', name: 'Gold', cls: 'metals', score: -5.1, verdict: 'MIXED', buying: ['inst13f'], selling: ['tape'], legs: { tape: { s: -0.7, why: 'tape read -72' } },
      cot: { t: 'GC', name: 'Gold', date: '2026-12-08', groups: { mm: { label: 'Managed money', net: 98851, pct: 28.04, d4: -13490, p3y: 44.2 }, sw: { label: 'Swap dealers', net: -181784, pct: -51.57, d4: 24857, p3y: 12.8 } }, price: { regime_4w: 'long liquidation' } },
      flows: { aum: 230.2e9, w5: 367.5e6, w20: -948.3e6, w60: 1e9 }, etfs_n: 17, etfs: [{ t: 'GLD', name: 'SPDR Gold Shares', w20: -682e6, tape: -64.8 }, { t: 'IAU', name: 'iShares Gold Trust', w20: -68e6 }] },
    { id: 'bitcoin', name: 'Bitcoin', cls: 'crypto', score: -14.6, verdict: 'MIXED', buying: [], selling: [], legs: {},
      cot: { t: 'BTC', name: 'Bitcoin', date: '2026-12-08', groups: { am: { label: 'Asset managers', net: 1937, pct: 10.21, p3y: 1.9 }, lf: { label: 'Hedge funds', net: -2688, pct: -14.17, p3y: 97.4 } }, price: {} },
      flows: { aum: 57e9, w5: -420e6, w20: -5.3e9 }, etfs: [] },
    { id: 'sp500', name: 'S&P 500', cls: 'stocks', score: -9.9, verdict: 'MIXED', cot: { t: 'ES', groups: {} }, flows: { aum: 1e12, w20: 30.7e9 }, etfs: [{ t: 'VOO' }, { t: 'SPY' }] },
  ],
};
const SPY = { kind: 'etf', t: 'SPY', n: 'SPDR S&P 500 ETF Trust', score: -55.9, verdict: 'STRONG SELLING', buying: [], selling: ['flows'],
  legs: { flows: { s: -0.36, why: 'money out: $4.2B over 20 sessions', label: 'Creations and redemptions' } },
  fund: { cat: 'Size and Style', aum: 741.8e9, w5: -10.9e9, w20: -4.18e9, fee: 0.09, as_of: '2026-12-10' }, leveraged: false, inverse: false };

test('chart symbols that stand for a market point to it, plain tickers do not', () => {
  const at = (s) => { const k = B.assetKey(s); const m = B.findMarket(ASSETS, k); return m && m.id; };
  assert.strictEqual(at('BTCUSDT'), 'bitcoin');
  assert.strictEqual(at('BINANCE:BTCUSDT'), 'bitcoin');
  assert.strictEqual(at('BTC-USD'), 'bitcoin');
  assert.strictEqual(at('GC=F'), 'gold');
  assert.strictEqual(at('MGC1!'), 'gold');
  assert.strictEqual(at('XAUUSD'), 'gold');
  assert.strictEqual(at('^GSPC'), 'sp500');
  assert.strictEqual(at('MES1!'), 'sp500');
  for (const s of ['BTC', 'ES', 'NVDA', 'SPY', 'GLD', '']) assert.strictEqual(B.assetKey(s), null, s);
  assert.strictEqual(B.findMarket(ASSETS, { root: 'ZZ' }), null);
});

test('a market brief: smart money, futures positioning, ETF flows and its funds', () => {
  const b = B.buildMarketBrief('GC=F', B.findMarket(ASSETS, { root: 'GC' }), ASSETS);
  assert.strictEqual(b.kind, 'market');
  assert.strictEqual(b.name, 'Gold');
  assert.strictEqual(b.sector, 'Metals');
  const row = (id) => b.rows.find(r => r.id === id);
  assert.strictEqual(row('smart').value, 'Mixed, score -5');
  assert.strictEqual(row('smart').sub, 'buying: 13F managers in its ETFs · selling: Tape accumulation of its ETFs');
  assert.strictEqual(row('positioning').value, 'Managed money long 28% of open interest');
  assert.strictEqual(row('positioning').sub, '3-year percentile 44 · 4 weeks: long liquidation');
  assert.match(row('positioning').tip, /Swap dealers: net -181,784 contracts/);
  assert.strictEqual(row('flows').value, 'money out $948M over 20 days');
  assert.strictEqual(row('flows').sub, '5 days +$368M · $230.2B in its ETFs');
  assert.strictEqual(row('etfs').value, 'GLD, IAU');
  assert.strictEqual(row('etfs').chart, 'GLD');
  const btc = B.buildMarketBrief('BTCUSDT', B.findMarket(ASSETS, { id: 'bitcoin' }), ASSETS);
  const pos = btc.rows.find(r => r.id === 'positioning');
  assert.strictEqual(pos.value, 'Asset managers long 10% of open interest');
  assert.match(pos.sub, /^hedge funds short 14% of open interest/);
  assert.ok(!btc.rows.some(r => r.id === 'etfs'), 'no funds listed, no row');
});

test('a fund brief: money in and out and the market it belongs to', () => {
  const b = B.buildBrief('SPY', { smart: SPY, inst: INST, funds: null, assets: ASSETS }, CAL, NOW);
  assert.strictEqual(b.kind, 'fund');
  assert.strictEqual(b.sector, 'Size and Style');
  assert.deepStrictEqual(b.rows.map(r => r.id), ['smart', 'flows', 'market', 'inst']);
  const row = (id) => b.rows.find(r => r.id === id);
  assert.strictEqual(row('smart').value, 'Strong selling, score -56');
  assert.strictEqual(row('flows').value, 'money out $4.2B over 20 days');
  assert.strictEqual(row('flows').sub, '5 days -$10.9B · $741.8B fund · fee 0.09%');
  assert.strictEqual(row('market').value, 'S&P 500: Mixed, score -10');
  assert.strictEqual(row('market').sub, 'its ETFs: money in $30.7B over 20 days');
  assert.ok(!b.rows.some(r => r.id === 'earnings' || r.id === 'congress'));
});

test('a market symbol reads the market list once and shows its market', async () => {
  const asked = [];
  const sb = new B.SymbolBrief({ fetchDoc: async (p) => { asked.push(p); return p === B.ASSETS_DOC ? ASSETS : (p.endsWith('/SPY.json') && p.includes('smart-money') ? SPY : null); }, now: () => NOW });
  const b = await sb.show('BINANCE:BTCUSDT');
  assert.strictEqual(b.symbol, 'BTCUSDT');
  assert.strictEqual(b.name, 'Bitcoin');
  await sb.show('GC=F');
  assert.strictEqual(sb.state().name, 'Gold');
  assert.strictEqual(asked.filter(p => p === B.ASSETS_DOC).length, 1, 'the market list is cached');
  const f = await sb.show('SPY');
  assert.strictEqual(f.kind, 'fund');
  assert.ok(f.rows.some(r => r.id === 'market'));
  assert.strictEqual(await sb.show('PL=F'), null, 'a market the engines do not cover clears the brief');
  assert.strictEqual(sb.state(), null);
});

test('headlines: only this ticker, https links, newest first, three at most', () => {
  const { headlinesFor } = require('../src/main/brief');
  const doc = {
    news: [
      { title: 'Old NVDA story', source: 'A', date: '2026-12-10 08:00:00', url: 'https://example.com/1', ticker: 'NVDA' },
      { title: 'Chip stocks slide', source: 'B', date: '2026-12-11 06:00:00', url: 'https://example.com/2', ticker: 'AMD,NVDA' },
      { title: 'Not https', source: 'C', date: '2026-12-11 07:00:00', url: 'http://example.com/3', ticker: 'NVDA' },
      { title: 'Apple only', source: 'D', date: '2026-12-11 07:00:00', url: 'https://example.com/4', ticker: 'AAPL' },
    ],
    blogs: [
      { title: 'chip stocks slide', source: 'E', date: '2026-12-11 09:00:00', url: 'https://example.com/5', ticker: 'NVDA' },
      { title: 'Newest', source: 'F', date: '2026-12-11 10:00:00', url: 'https://example.com/6', ticker: 'NVDA' },
      { title: 'BRK note', source: 'G', date: '2026-12-11 10:00:00', url: 'https://example.com/7', ticker: 'BRK.B' },
    ],
  };
  assert.deepStrictEqual(headlinesFor(doc, 'NVDA').map(h => h.title), ['Newest', 'Chip stocks slide', 'Old NVDA story']);
  assert.deepStrictEqual(headlinesFor(doc, 'BRK-B').map(h => h.source), ['G']);
  assert.deepStrictEqual(headlinesFor(null, 'NVDA'), []);
});

test('insider and 8-K rows read the insider history and the week of 8-Ks', () => {
  const INS = { ticker: 'NVDA', last_12_months: { buy_usd: 25e6, sell_usd: 410e6, buyers: 1, sellers: 9 },
    transactions: [['2026-12-01', 'sell', 3e6, 1, 1, 'A Person', 'Director', true, '2026-12-02'], ['2026-11-20', 'buy', 25e6, 1, 1, 'B Person', 'CEO', false, '2026-11-21']] };
  const EK = { item_labels: { '5.02': 'Officer change' }, by_ticker: { NVDA: [{ filed_at: '2026-12-11T17:00:00-05:00', items: ['5.02', '9.01'], headline: 'A director left' }] } };
  const b = B.buildBrief('NVDA', { smart: SMART, inst: INST, funds: FUNDS, insiders: INS, eightk: EK }, CAL, NOW);
  const ins = b.rows.find(r => r.id === 'insiders'), ek = b.rows.find(r => r.id === '8k');
  assert.ok(ins && /bought \$25M/.test(ins.value) && /sold \$410/.test(ins.value), JSON.stringify(ins));
  assert.ok(/latest buy 2026-11-20 by B Person/.test(ins.sub), ins.sub);
  assert.ok(ek && ek.value === '1 filing' && /5\.02 Officer change/.test(ek.sub) && ek.tone === 'warn', JSON.stringify(ek));
  assert.strictEqual(B.insiderRow({ last_12_months: { buy_usd: 0, sell_usd: 0 } }, 'X'), null);
  assert.strictEqual(B.eightKRow({ by_ticker: {} }, 'X'), null);
});

test('risk versus reward row from the meter board', () => {
  const doc = { columns: ['s', 'd', 'pdn', 'pup', 'mtg', 'mst', 'mev', 'sh1', 'dn5'], rows: [['SPY', '2026-12-16', 0.06, 0.12, 0.41, 0.38, 0.12, 1.1, 1], ['BRK.B', '2026-12-16', 0.05, 0.1, 0.3, 0.5, -0.2, 0.4, 0.7]] };
  const r = B.rrRow(B.rrBoardRow(doc, 'SPY'), 'SPY');
  assert.strictEqual(r.value, 'Target first 41%, stop first 38%');
  assert.strictEqual(r.tone, 'good');
  assert.ok(r.sub.indexOf('stop -6.0%, target +12.0% in 3 months') === 0, r.sub);
  assert.strictEqual(r.href, '/risk-reward.html#t=SPY');
  const b = B.rrRow(B.rrBoardRow(doc, 'BRK-B'), 'BRK-B');
  assert.strictEqual(b.tone, 'bad');
  assert.strictEqual(b.href, '/risk-reward.html#t=BRK.B');
  assert.strictEqual(B.rrRow(B.rrBoardRow(doc, 'ZZZ'), 'ZZZ'), null);
  const brief = B.buildBrief('NVDA', { smart: SMART, inst: INST, funds: FUNDS, rr: { columns: doc.columns, rows: [['NVDA', '2026-12-16', 0.15, 0.3, 0.35, 0.45, -0.05, 0.9, 1.6]] } }, CAL, NOW);
  assert.strictEqual(brief.rows[1].id, 'riskreward');
});
