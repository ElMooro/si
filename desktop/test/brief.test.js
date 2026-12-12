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
  assert.strictEqual(row('inst').sub, 'net bought $15.1B · 68% of shares');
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
  assert.strictEqual(asked.length, 3);
  await sb.show('NVDA');
  assert.strictEqual(asked.length, 3, 'cached');
  // The user moves on before the first symbol has loaded: only the newest one is shown.
  const p1 = sb.show('AAPL'), p2 = sb.show('MU');
  assert.strictEqual(await p1, null);
  assert.strictEqual((await p2).symbol, 'MU');
  assert.strictEqual(sb.state().symbol, 'MU');
  cal = CAL;
  const r = sb.rebuild();
  assert.strictEqual(r.rows.find(x => x.id === 'earnings').date, '2026-12-17');
  assert.strictEqual(shown[shown.length - 1], r);
  // A symbol with no engine documents (crypto, an index) clears the brief.
  await sb.show('BTCUSDT');
  assert.strictEqual(sb.state(), null);
  assert.strictEqual(shown[shown.length - 1], null);
});
