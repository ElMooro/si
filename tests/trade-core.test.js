/* The trading journal's arithmetic (jh-trade-core.js). Every trade in this file is made up for the test. */
const test = require('node:test'), assert = require('node:assert'), fs = require('node:fs'), path = require('node:path');
const C = require('../jh-trade-core.js');
const near = (a, b, e = 0.01) => assert.ok(Math.abs(a - b) <= e, `${a} is not ${b}`);
const read = (txt, name) => { const f = C.open(txt, name); return { f, ...C.fills(f, name) }; };

const FILES = {
  robinhood: `"Activity Date","Process Date","Settle Date","Instrument","Description","Trans Code","Quantity","Price","Amount"
"3/20/2026","3/20/2026","3/21/2026","AAPL","Apple","Sell","10","$210.00","$2,100.00"
"3/10/2026","3/10/2026","3/11/2026","AAPL","Cash Div: R/D 2026-02-10","CDIV","","","$2.60"
"3/05/2026","3/5/2026","3/6/2026","","ACH Deposit","ACH","","","$5,000.00"
"3/02/2026","3/2/2026","3/3/2026","AAPL","Apple","Buy","10","$200.00","($2,000.00)"
"3/02/2026","3/2/2026","3/3/2026","SPY","SPY 4/17/2026 Call $600.00","BTO","1","$4.10","($410.04)"`,
  fidelity: `


Brokerage

Run Date,Action,Symbol,Description,Type,Quantity,Price ($),Commission ($),Fees ($),Accrued Interest ($),Amount ($),Settlement Date
03/20/2026, YOU SOLD APPLE INC (AAPL) (Cash), AAPL, APPLE INC,Cash,-10,210,1.00,0.05,,2098.95,03/21/2026
03/12/2026, DIVIDEND RECEIVED APPLE INC (AAPL) (Cash), AAPL, APPLE INC,Cash,,,,,,2.60,
03/02/2026, YOU BOUGHT APPLE INC (AAPL) (Cash), AAPL, APPLE INC,Cash,10,200,1.00,,,-2001,03/03/2026
03/02/2026, YOU BOUGHT FIDELITY GOVERNMENT MONEY MARKET (SPAXX), SPAXX, FIDELITY GOVT,Cash,500,1,,,,-500,

"The data and information in this spreadsheet is provided to you solely for your use"`,
  schwab: `"Transactions  for account XXXX-4321 as of 03/21/2026"
"Date","Action","Symbol","Description","Quantity","Price","Fees & Comm","Amount"
"03/20/2026","Sell","AAPL","APPLE INC","10","$210.00","$0.02","$2099.98"
"03/03/2026 as of 03/02/2026","Buy","AAPL","APPLE INC","10","$200.00","","-$2000.00"
"03/01/2026","MoneyLink Transfer","","Tfr BANK","","","","$9000.00"`,
  ibkr: `Statement,Header,Field Name,Field Value
Statement,Data,BrokerName,Interactive Brokers
Trades,Header,DataDiscriminator,Asset Category,Currency,Symbol,Date/Time,Quantity,T. Price,C. Price,Proceeds,Comm/Fee,Basis,Realized P/L,MTM P/L,Code
Trades,Data,Order,Stocks,USD,AAPL,"2026-03-02, 10:30:00",10,200,201,-2000,-1,2001,0,10,O
Trades,Data,Order,Stocks,USD,AAPL,"2026-03-20, 11:00:00",-10,210,209,2100,-1,-2001,98,10,C
Trades,SubTotal,,Stocks,USD,AAPL,,0,,,100,-2,0,98,20,
Trades,Data,Order,Stocks,EUR,SAP,"2026-03-20, 11:00:00",5,210,209,-1050,-1,1051,0,10,O
Trades,Header,DataDiscriminator,Asset Category,Currency,Symbol,Date/Time,Quantity,T. Price,,Proceeds,Comm in USD,,,MTM in USD,Code
Trades,Data,Order,Forex,USD,EUR.USD,"2026-03-20, 11:00:00",1000,1.1,,-1100,-2,,,0,`,
  webull: `Name,Symbol,Side,Status,Filled,Total Qty,Price,Avg Price,Time-in-Force,Placed Time,Filled Time
Apple,AAPL,Sell,Filled,10,10,@209.00,210.00,DAY,03/20/2026 10:00:00 EDT,03/20/2026 10:00:03 EDT
Apple,AAPL,Buy,Cancelled,0,10,@150.00,,DAY,03/10/2026 10:00:00 EDT,
Apple,AAPL,Buy,Filled,10,10,@200.50,200.00,DAY,03/02/2026 10:00:00 EST,03/02/2026 10:00:03 EST`,
  coinbase: `
Transactions
User,Someone,x
ID,Timestamp,Transaction Type,Asset,Quantity Transacted,Price Currency,Price at Transaction,Subtotal,Total (inclusive of fees and/or spread),Fees and/or Spread,Notes
a1b2c3d4,2026-03-20 15:00:00 UTC,Sell,BTC,0.1,USD,$70000.00,$7000.00,$6958.00,$42.00,Sold 0.1 BTC
a1b2c3d5,2026-03-10 15:00:00 UTC,Staking Income,ETH,0.001,USD,$2000,$2,$2,$0.00,
a1b2c3d6,2026-03-02 15:00:00 UTC,Buy,BTC,0.1,USD,$60000.00,$6000.00,$6036.00,$36.00,Bought 0.1 BTC`,
  kraken: `"txid","ordertxid","pair","time","type","ordertype","price","cost","fee","vol","margin","misc","ledgers"
"TAAAA-1","O1","XXBTZUSD","2026-03-02 10:00:00.1234","buy","limit",60000.0,6000.0,9.6,0.1,0.0,"","L1"
"TAAAA-2","O2","XXBTZUSD","2026-03-20 10:00:00.1234","sell","limit",70000.0,7000.0,11.2,0.1,0.0,"","L2"`,
  binance: `Date(UTC),Pair,Side,Price,Executed,Amount,Fee
2026-03-20 10:00:00,BTCUSDT,SELL,70000,0.1BTC,7000USDT,7USDT
2026-03-02 10:00:00,BTCUSDT,BUY,60000,0.1BTC,6000USDT,6USDT`,
  europe: `Datum;Date;Symbol;Side;Quantity;Price;Fees
x;20.03.2026;AAPL;Sell;10;210,00;1,00
x;02.03.2026;AAPL;Buy;10;200,00;1,00`
};
const WANT = { robinhood: [100, 0], fidelity: [97.95, 2.05], schwab: [99.98, 0.02], ibkr: [98, 2], webull: [100, 0], coinbase: [922, 78], kraken: [979.2, 20.8], binance: [987, 13], europe: [98, 2] };
for (const k of Object.keys(FILES)) test('reads a ' + k + ' file: one trade, the right result', () => {
  const z = read(FILES[k], k + '.csv'); assert.equal(z.f.sure, true); assert.equal(z.fills.length, 2, JSON.stringify(z));
  const m = C.merge([], z.fills); assert.equal(m.put.length, 1); assert.equal(m.orphans.length, 0);
  const x = C.derive(m.put[0]); assert.equal(x.closed, true); near(x.net, WANT[k][0]); near(x.fees, WANT[k][1]); assert.equal(x.from, '2026-03-02'); assert.equal(x.to, '2026-03-20');
  assert.equal(m.put[0].kind, /coinbase|kraken|binance/.test(k) ? 'coin' : 'stock'); assert.equal(m.put[0].ticker, m.put[0].kind === 'coin' ? 'BTC' : 'AAPL');
});
test('every line that is not a trade is named, none is lost', () => {
  const z = read(FILES.robinhood), n = Object.values(z.left).reduce((a, b) => a + b, 0); assert.equal(n + z.fills.length, 5); assert.equal(z.left.options, 1); assert.equal(z.left.dividend, 1); assert.equal(z.left['money or coins moved'], 1);
  const i = read(FILES.ibkr); assert.equal(i.left['trades in EUR'], 1); assert.equal(i.left['currencies, futures or bonds'], 1);
  assert.equal(read(FILES.webull).left['orders that were not filled'] || read(FILES.webull).left['no date'], 1); assert.equal(read(FILES.fidelity).left['cash funds'], 1);
});
test('an account number never goes further than its last four digits', () => {
  const z = read('Account Number,Trade Date,Symbol,Action,Quantity,Price\n123456789,2026-03-02,AAPL,Buy,1,200\n123456789,2026-03-03,AAPL,Sell,1,201', 'x'); assert.ok(!JSON.stringify(z.fills).includes('123456789')); assert.match(z.fills[0].ac, /6789$/);
});
test('loading the same file twice changes nothing, and his notes stay when a longer file comes', () => {
  const a = read(FILES.robinhood, 'R').fills, one = C.merge([], a).put.map((t) => ({ ...t, thesis: 'why', rating: 4 }));
  const again = C.merge(one, read(FILES.robinhood, 'R').fills); assert.equal(again.put.length + again.drop.length, 0); assert.equal(again.known, 2);
  const longer = FILES.robinhood + '\n"2/02/2026","2/2/2026","2/3/2026","AAPL","Apple","Buy","5","$190.00","($950.00)"\n"3/25/2026","3/2/2026","3/3/2026","AAPL","Apple","Sell","5","$220.00","$1,100.00"';
  const l = C.merge(one, read(longer, 'R').fills); assert.equal(l.put.length, 1); assert.equal(l.put[0].id, one[0].id); assert.equal(l.put[0].thesis, 'why'); assert.equal(l.put[0].rating, 4);
  const x = C.derive(l.put[0]); assert.equal(x.closed, true); near(x.net, 10 * 210 + 5 * 220 - 2000 - 950);
});
test('a trade he typed is taken over by the same trade from the file, with his words', () => {
  const typed = { id: 't_1', ticker: 'AAPL', direction: 'LONG', entry_date: '2026-03-02', entry_price: 200.1, n_shares: 10, status: 'OPEN', thesis: 'mine' };
  const m = C.merge([typed], read(FILES.robinhood, 'R').fills); assert.deepEqual(m.drop, ['t_1']); assert.equal(m.put[0].thesis, 'mine'); assert.equal(m.typed, 1);
});
const F = (d, s, q, p, f, x) => ({ d, t: '', sym: 'AAA', coin: false, s, q, p, f: f || 0, ac: '', i: C.hash(d + s + q + p), ...x });
test('partial sales, buying more, several trades in a row, and a sale without its purchase', () => {
  const z = C.trips([F('2026-01-02', 'S', 3, 9), F('2026-01-05', 'B', 10, 10, 1), F('2026-01-06', 'B', 10, 8), F('2026-01-09', 'S', 5, 12), F('2026-01-20', 'S', 15, 11, 1), F('2026-02-02', 'B', 4, 20)]);
  assert.equal(z.orphans.length, 1); assert.equal(z.trades.length, 2);
  const a = C.derive({ kind: 'stock', direction: 'LONG', fills: z.trades[0].fills }), b = C.derive({ kind: 'stock', direction: 'LONG', fills: z.trades[1].fills });
  near(a.net, 5 * 12 + 15 * 11 - 180 - 2); near(C.sum(a.real.map((e) => e.v)), a.net); assert.equal(a.adds, 1); assert.equal(a.down, 1); near(a.entry, 9); assert.equal(a.days, 15);
  assert.equal(b.closed, false); near(b.held, 4); near(b.avg, 20);
  const same = C.trips([F('2026-01-05', 'S', 10, 11), F('2026-01-05', 'B', 10, 10)]); assert.equal(same.trades.length, 1); assert.equal(same.orphans.length, 0);
});
test('a short, a flip and a split', () => {
  const z = C.trips([F('2026-01-05', 'S', 10, 50, 0, { short: true }), F('2026-01-09', 'B', 10, 40, 0, { cover: true })]); assert.equal(z.trades[0].dir, 'SHORT'); near(C.derive({ direction: 'SHORT', fills: z.trades[0].fills }).net, 100);
  const s = C.trips([F('2026-01-05', 'B', 10, 100), F('2026-01-07', 'X', 30, 0), F('2026-01-09', 'S', 40, 30)]), x = C.derive({ direction: 'LONG', fills: s.trades[0].fills }); assert.equal(s.trades.length, 1); assert.equal(x.closed, true); near(x.net, 200); near(x.entry, 25);
});
test('a crumb of a coin left by a fee taken in the coin does not keep the trade open', () => { const z = C.trips([F('2026-01-05', 'B', 1, 100, 0, { coin: true }), F('2026-01-09', 'S', 0.999, 120, 0, { coin: true }), F('2026-02-09', 'B', 1, 100, 0, { coin: true })]); assert.equal(z.trades.length, 2); assert.equal(C.derive({ kind: 'coin', direction: 'LONG', fills: z.trades[0].fills }).closed, true); });
test('random trading: money in less money out is the sum of the results', () => {
  let s = 5; const R = () => (s = (s * 16807) % 2147483647) / 2147483647;
  for (let n = 0; n < 200; n++) {
    let pos = 0, cash = 0, px = 50, L = [], fee = 0; const d0 = C.ms('2025-01-01');
    for (let i = 0; i < 40; i++) { px *= 1 + (R() - 0.5) / 10; const q = Math.ceil(R() * 9), p = C.derive ? Math.round(px * 100) / 100 : 0, f = Math.round(R() * 100) / 100, d = C.iso(d0 + i * 864e5), sell = pos > 0 && R() > 0.45, k = sell ? Math.min(pos, q) : q; L.push(F(d, sell ? 'S' : 'B', k, p, f)); pos += sell ? -k : k; cash += sell ? k * p : -k * p; fee += f; }
    const T = C.trips(L).trades.map((c) => C.derive({ direction: 'LONG', fills: c.fills })), held = T.reduce((a, x) => a + x.basis, 0), left = T.reduce((a, x) => a + x.feesLeft, 0), net = T.reduce((a, x) => a + x.net, 0);
    near(net, cash + held - fee + left, 1e-6);
  }
});
test('the engine and the page work out the same trade (shared cases)', () => {
  const S = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/trading-journal/derive.json')));
  for (const c of S.cases) { const x = C.derive(c.trade); for (const [k, v] of Object.entries(c.want)) typeof v === 'number' ? near(x[k], v, 1e-4) : assert.deepEqual(x[k], v, c.name + ' ' + k); }
});
const B = (from, closes) => closes.map((c, i) => [C.iso(C.ms(from) + i * 864e5), c, c * 1.01, c * 0.99, c]);
test('the same dollars in the S&P 500, the worst point, and a later split', () => {
  const t = { direction: 'LONG', fills: [F('2026-01-05', 'B', 10, 100), F('2026-01-08', 'S', 10, 110)] }, px = B('2026-01-04', [50, 50, 40, 45, 55, 56]), spy = B('2026-01-04', [500, 500, 505, 510, 520, 530]);
  const b = C.beside(t, C.derive(t), px, spy); near(b.spx, 40); near(b.spxPct, 4); assert.equal(b.split, 2); near(b.worst, 100 * (39.6 / 50 - 1)); assert.equal(b.odd.length, 0);
  const o = { direction: 'LONG', fills: [F('2026-01-05', 'B', 10, 100)] }, c = C.beside(o, C.derive(o), px, spy); near(c.value, 20 * 56); near(c.open, 120); near(c.spx, 60);
  const bad = { direction: 'LONG', fills: [F('2026-01-05', 'B', 10, 71)] }; assert.deepEqual(C.beside(bad, C.derive(bad), px, spy).odd, ['2026-01-05']);
});
test('results, falls, streaks, score and luck', () => {
  const T = [5, -2, 3, -4, 6, 1, 1, -3, 8, 2, 2, -1].map((v, i) => { const t = { direction: 'LONG', fills: [F(C.iso(C.ms('2026-01-01') + i * 3 * 864e5), 'B', 1, 100), F(C.iso(C.ms('2026-01-02') + i * 3 * 864e5), 'S', 1, 100 + v)] }; return { t, x: C.derive(t), b: {} }; });
  const s = C.stats(T); assert.equal(s.closed, 12); assert.equal(s.wins, 8); near(s.net, 18); near(s.pf, 28 / 10); near(s.dd, 4); assert.deepEqual(s.run, { win: 3, lose: 1, now: -1 });
  const k = C.score(T); assert.ok(k.total > 40 && k.total <= 100); assert.equal(C.score(T.slice(0, 9)).need, 1); assert.equal(C.scoreLine(T).length, 3);
  const l = C.luck(s.list.map((z) => z.x.pct)); assert.ok(l.up > 80 && l.lo < l.hi); const o = C.orders(s.list.map((z) => z.x.net)); assert.ok(o.calm <= o.typical && o.typical <= o.bad); assert.equal(o.fan.length, 13);
  assert.deepEqual(C.orders(s.list.map((z) => z.x.net)).typical, o.typical); near(C.sum(C.periods(T, 'month').map((p) => p.v)), 18);
});
test('a file it cannot read says so and lets him pick the columns', () => { const f = C.open('a,b,c,d\n1,2,3,4'); assert.equal(f.sure, false); assert.equal(C.open('').bad, 'The file is empty.'); });
