'use strict';
// institutional-money.html (jh-institutional-money.js): the desk over what justhodl-institutions and justhodl-etf-universe publish.
// The documents here are made up in the engines' own shapes.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const ROOT = path.join(__dirname, '..');
const M = require(path.join(ROOT, 'jh-institutional-money.js'));
const SRC = fs.readFileSync(path.join(ROOT, 'jh-institutional-money.js'), 'utf8');
const PAGE = fs.readFileSync(path.join(ROOT, 'institutional-money.html'), 'utf8');
const text = (html) => html.replace(/<[^>]+>/g, ' ').replace(/&amp;/g, '&').replace(/&#39;/g, "'").replace(/\s+/g, ' ').trim();
const MINUS = '−', DASH = '–';

const stock = (t, n, net, o = {}) => Object.assign({ t, n, sec: 'Technology', ind: 'Semiconductors', etf: false, h: 100, hb: 90, new: 12, closed: 2, add: 40, cut: 30, flat: 16, first: 1, sh: 5e8, shb: 4.8e8, net_sh: 2e7,
  net, buy: Math.max(net, 0) + 1e9, sell: Math.max(-net, 0) + 1e9, val: 9e10, px: 180.5, out: 61.2, puts: 3e6, calls: 4e6, split: null, life: null, valb: 8e10 }, o);
const manager = (cik, name, value, net, o = {}) => Object.assign({ cik, name, value, n: 50, bought: Math.max(net, 0) + 5e8, sold: Math.max(-net, 0) + 5e8, net, new: 3, closed: 2, added: 20, cut: 15, filed: '2026-08-14',
  comparable: true, amended: false, thousands: false, top_buy: ['AAA', 4e8], top_sell: ['BBB', -3e8], top_pos: ['AAA', 2e9] }, o);
const H = {
  schema: 'institutions.v1', period: '2026-06-30', prior: '2026-03-31', generated_at: '2026-11-30T04:28:13+00:00', note: 'Counts and dollars are filed positions of managers that reported in both quarters.',
  totals: { managers: 8857, managers_in_both: 8455, value_usd: 74.97e12, bought_usd: 5.97e12, sold_usd: 5.24e12, net_usd: 0.729e12, stocks_value_usd: 65.1e12, etfs_value_usd: 9.66e12, stocks_net_usd: 0.52e12, etfs_net_usd: 0.38e12,
    new_listings_value_usd: 0.865e12, gone_value_usd: 0.133e12 },
  quality: { rows_value_and_shares_disagree: 5004, splits_read: 43, same_security_new_cusip: 207, managers_whose_book_changed_size: 150, named_share_pct: 99.73 },
  quarters: [{ period: '2026-03-31', filers: 8871 }, { period: '2026-06-30', filers: 8857 }],
  sectors: [{ name: 'Technology', n: 3, val: 2e13, buy: 1.7e12, sell: 1.5e12, net: 2e11, new: 500, closed: 300, add: 9, cut: 8, bought_most: ['AAA'], sold_most: ['BBB'], net_pct: 0.82 },
    { name: 'Energy', n: 2, val: 2.5e12, buy: 2e11, sell: 2.4e11, net: -4e10, new: 50, closed: 70, add: 4, cut: 6, bought_most: ['EEE'], sold_most: ['FFF'], net_pct: -1.6 }],
  industries: [{ name: 'Semiconductors', sector: 'Technology', n: 2, val: 1e13, buy: 7e11, sell: 6e11, net: 1e11, new: 10, closed: 5, add: 3, cut: 2, bought_most: ['AAA'], sold_most: ['BBB'], net_pct: 0.9 }],
  boards: { bought: Array.from({ length: 12 }, (_, i) => stock('B' + i, 'Bought ' + i, (12 - i) * 1e9)), sold: [stock('BBB', 'Beta Corp', -9e9), stock('CCC', 'Gamma Corp', -2e9)], new_positions: [stock('AAA', 'Alpha Inc.', 5e9, { new: 77 })],
    closed_positions: [stock('BBB', 'Beta Corp', -9e9, { closed: 44 })], holders_up: [stock('AAA', 'Alpha Inc.', 5e9)], holders_down: [stock('BBB', 'Beta Corp', -9e9, { h: 80, hb: 95 })],
    etfs_bought: [stock('FND', 'A Fund ETF', 3e9, { etf: true, ind: null })], etfs_sold: [], most_held: [stock('AAA', 'Alpha Inc.', 5e9)], largest: [stock('AAA', 'Alpha Inc.', 5e9)],
    puts: [stock('AAA', 'Alpha Inc.', 5e9)], calls: [stock('AAA', 'Alpha Inc.', 5e9)], new_listings: [stock('IPO', 'Newly Listed', 0, { life: 'new listing', hb: 0, valb: 0 })], gone: [stock('GON', 'Acquired Co', 0, { life: 'gone', h: 0, val: 0 })] },
  moves: { buys: [{ t: 'AAA', name: 'Alpha Inc.', manager: 'Big Manager LLC', cik: 111, sh: 1e7, pct: 118.1, usd: 1.8e10, status: 'added' }], sells: [{ t: 'BBB', name: 'Beta Corp', manager: 'Other Manager', cik: 222, sh: -5e6, pct: -40, usd: -6e9, status: 'cut' }] },
  managers: { largest: [manager(111, 'Big Manager LLC', 6.7e12, 1.1e11), manager(222, 'Other Manager', 3e12, -2e10)], bought_most: [manager(111, 'Big Manager LLC', 6.7e12, 1.1e11)], sold_most: [manager(222, 'Other Manager', 3e12, -2e10)] },
};
const T = { schema: 'institutions-ticker.v1', ticker: 'AAA', name: 'Alpha Inc.', sector: 'Technology', industry: 'Semiconductors', etf: false, life: null, period: '2026-06-30', prior: '2026-03-31',
  summary: { holders: 6106, holders_before: 6000, new: 98, closed: 84, added: 2461, cut: 2855, unchanged: 526, put_holders: 174, call_holders: 128, split: null, pct_out: 66.71, shares: 9.695e9, shares_before: 9.456e9,
    bought_usd: 81.87e9, sold_usd: 65.49e9, net_usd: 16.38e9, value: 2.805e12, price: 289.36, put_sh: 157e6, call_sh: 188e6 },
  columns: ['cik', 'manager', 'shares', 'value_usd', 'change_sh', 'change_pct', 'change_usd', 'status'],
  holders: [[111, 'Big Manager LLC', 1.163e9, 3.365e11, 1.83e7, 1.6, 5.3e9, 'added'], [222, 'Other Manager', 9.59e8, 2.78e11, -2e6, -0.2, -5.8e8, 'cut']],
  buyers: [[111, 'Big Manager LLC', 1.163e9, 3.365e11, 1.83e7, 1.6, 5.3e9, 'added']], sellers: [[222, 'Other Manager', 9.59e8, 2.78e11, -2e6, -0.2, -5.8e8, 'cut']],
  quarters: [['2025-12-31', 5893, 9.3e9, 2.3e12], ['2026-03-31', 6000, 9.456e9, 2.4e12], ['2026-06-30', 6106, 9.695e9, 2.805e12]] };
const MG = { schema: 'institutions-manager.v1', period: '2026-06-30', prior: '2026-03-31', cik: 111, name: 'Big Manager LLC', value: 2.99e11, n: 29, bought: 1.9e10, sold: 4e9, net: 1.5e10, new: 1, closed: 1, added: 7, cut: 6,
  filed: '2026-08-14', comparable: true, amended: false, thousands: false,
  holdings: [['AAA', 'Alpha Inc.', 'Semiconductors', 2.28e8, 6.6e10, 22.04, 0, 0, 0, 'unchanged'], ['BBB', 'Beta Corp', 'Banks', 1e8, 4e9, 1.3, -2e7, -16.7, -8e8, 'cut']],
  buys: [['CCC', 'Gamma Corp', 'Software', 5e6, 9e8, 0.3, 5e6, null, 9e8, 'new']], sells: [['BBB', 'Beta Corp', 'Banks', 1e8, 4e9, 1.3, -2e7, -16.7, -8e8, 'cut']], sectors: [['Technology', 6.8e10, 9e8], ['Financial Services', 1e11, -2.6e9]] };
const fund = (t, name, w5, o = {}) => Object.assign({ t, name, issuer: 'Issuer A', cls: 'Equity', cat: 'Size and Style', focus: 'Large Cap', region: 'North America', lev: false, active: false, aum: 1e11, nav: 100, shares: 1e9,
  as_of: '2026-11-27', src: 'issuer', current: true, w1: w5 / 5, w5, w20: w5 * 3, w60: null, run: w5 > 0 ? 4 : -3, days: 40, p5: 100 * w5 / 1e11, p20: 300 * w5 / 1e11, n_hold: 500 }, o);
const grp = (name, w5, o = {}) => Object.assign({ name, n: 10, aum: 1e12, w1: w5 / 5, w5, w20: w5 * 3, w60: null, in5: 6, out5: 4, top_in: ['VVV'], top_out: ['ZZZ'], pct5: 100 * w5 / 1e12, pct20: 300 * w5 / 1e12 }, o);
const look = (t, n, lt5) => ({ t, n, sec: 'Technology', ind: 'Semiconductors', etf: false, funds: 800, sh: 2.2e9, val: 7.7e11, out: 15.19, lt1: lt5 / 5, lt5, lt20: lt5 * 3, cap: 5.2e12, lt5_bp: 1e4 * lt5 / 5.2e12 });
const U = { schema: 'etf-universe.v1', as_of: '2026-11-27', generated_at: '2026-11-30T12:13:00+00:00', note: "A fund's flow is the shares it created or redeemed times its NAV.",
  totals: { funds: 7345, current: 7224, aum: 18.07e12, w1: 13.3e9, w5: 48.4e9, w20: 211e9, in5: 1633, out5: 1398 },
  sources: { funds: { issuer: 1296, etfg: 4573, fmp: 1476 }, aum_usd: { issuer: 7.36e12, etfg: 8.4e12, fmp: 2.3e12 }, holdings: { 'FMP holdings file': 6483, 'iShares fund download': 150, none: 706 }, splits_taken_out: 31, days_set_aside: 96, round_trips_netted: 9 },
  by: { asset_class: [grp('Equity', 41.6e9), grp('Fixed Income', 12.2e9), grp('Commodities', -2.6e9), grp('Not classified', null, { w1: null, w20: null, pct5: null })], category: [grp('Equity / Size and Style', 38.7e9), grp('Equity / Strategy', -12.7e9)],
    focus: [grp('Large Cap', 39e9)], issuer: [grp('Issuer A', 12e9)], region: [grp('North America', 30e9)], leverage: [grp('Unleveraged', 44e9), grp('Leveraged and inverse', 3.6e9)], management: [grp('Passive', 65e9), grp('Active', -17e9)] },
  boards: { in1: [fund('VVV', 'Big Index ETF', 14e9)], out1: [fund('ZZZ', 'Leaving ETF', -3e9)], in5: Array.from({ length: 11 }, (_, i) => fund('I' + i, 'Inflow fund ' + i, (11 - i) * 1e9)), out5: [fund('ZZZ', 'Leaving ETF', -3e9)],
    in20: [fund('VVV', 'Big Index ETF', 14e9)], out20: [fund('ZZZ', 'Leaving ETF', -3e9)], in5_pct: [fund('NEW', 'New ETF', 6e8, { aum: 7e8, p5: 85.7 })], out5_pct: [fund('ZZZ', 'Leaving ETF', -3e9, { p5: -42.1 })],
    runs_in: [fund('VVV', 'Big Index ETF', 14e9, { run: 40 })], runs_out: [fund('ZZZ', 'Leaving ETF', -3e9, { run: -19 })], largest: [fund('VVV', 'Big Index ETF', 14e9, { aum: 1.03e12 })] },
  lookthrough: { bought: [look('AAA', 'Alpha Inc.', 3.9e9)], sold: [look('BBB', 'Beta Corp', -1.7e8)], bought_bp: [look('AAA', 'Alpha Inc.', 3.9e9)], sold_bp: [look('BBB', 'Beta Corp', -1.7e8)], most_owned: [look('CCC', 'Gamma Corp', 1e6)] } };
const F = Object.assign(fund('VVV', 'Big Index ETF', 14e9), { schema: 'etf-universe-fund.v1', series_columns: ['date', 'flow_usd', 'shares', 'nav', 'source'],
  series: [['2026-11-24', 5e8, 1.1574e9, 721.7, 'issuer'], ['2026-11-25', -1.2e8, 1.1572e9, 719.9, 'issuer'], ['2026-11-27', 5.8e8, 1.158e9, 731.4, 'issuer']],
  notes: [['2026-11-04', 'share split 4 for 1 taken out']],
  holdings: { as_of: '2026-11-27', source: 'iShares fund download', n: 509, columns: ['ticker', 'name', 'weight_pct', 'shares', 'value_usd'], rows: [['AAA', 'ALPHA', 8.31, 1.96e8, 7e10], [null, 'USD CASH', 0.2, 1.7e9, 1.7e9]] },
  changes: { since: '2026-11-25', n: 2, lines: [['AAA', 'ALPHA', 1.96e8, 1.95e8, 1e6, 3.6e8, 'added'], [null, 'OLD LINE', 0, 5e5, -5e5, null, 'closed']] } });
const S = { schema: 'etf-universe-stock.v1', ticker: 'AAA', name: 'Alpha Inc.', n_funds: 832, etf_shares: 2.2e9, etf_value_usd: 7.7e11, pct_of_shares_out: 15.19,
  columns: ['fund', 'name', 'issuer', 'shares', 'weight_pct', 'value_usd', 'fund_flow_5d_usd', 'fund_aum_usd'], funds: [['VVV', 'Big Index ETF', 'Issuer A', 3.9e8, 7.69, 1.3e11, 1.4e10, 1.03e12], ['ZZZ', 'Leaving ETF', 'Issuer B', 1e7, 2.1, 3e9, -3e9, 4e9]] };

test('figures are written the way the desk writes them: a real minus sign, a dash for no reading', () => {
  assert.equal(M.money(74.97e12), '$74.97T');
  assert.equal(M.money(865.2e9), '$865B');
  assert.equal(M.money(81.87e9), '$81.9B');
  assert.equal(M.money(6.5e9), '$6.50B');
  assert.equal(M.moneySigned(-5.4e12), MINUS + '$5.40T');
  assert.equal(M.moneySigned(16.38e9), '+$16.4B');
  assert.equal(M.moneySigned(0), '$0');
  assert.equal(M.money(null), DASH);
  assert.equal(M.count(8857), '8,857');
  assert.equal(M.countSigned(-15), MINUS + '15');
  assert.equal(M.pctSigned(-1.234), MINUS + '1.23%');
  assert.equal(M.quarter('2026-06-30'), 'Q2 2026');
  assert.equal(M.day('2026-11-27'), 'Nov 27, 2026');
  assert.deepEqual(M.cell('run', -3), ['3 days out', 'out']);
  assert.deepEqual(M.cell('run', 1), ['1 day in', 'in']);
  assert.deepEqual(M.cell('pair', ['MRVL', 6493462819]), ['MRVL +$6.49B', '']);
  assert.deepEqual(M.cell('status', 'closed'), ['closed', 'out']);
  assert.deepEqual(M.cell('usds', undefined), [DASH, '']);
  assert.deepEqual(M.cell('bool', false), ['no', '']);
});

test('a list sorts both ways on any column; a row without the figure is last both ways; search and file follow what is shown', () => {
  const rows = [['B', 2], ['A', null], ['C', 10], ['D', -1]];
  assert.deepEqual(M.sorted(rows, 1, 'desc').map(r => r[0]), ['C', 'B', 'D', 'A']);
  assert.deepEqual(M.sorted(rows, 1, 'asc').map(r => r[0]), ['D', 'B', 'C', 'A']);
  assert.deepEqual(M.sorted(rows, 0, 'asc').map(r => r[0]), ['A', 'B', 'C', 'D']);
  assert.deepEqual(M.sorted([['x', ['T', 5]], ['y', ['U', -9]], ['z', null]], 1, 'asc', 'pair').map(r => r[0]), ['y', 'x', 'z'], 'a pair sorts by its dollars');
  assert.deepEqual(M.filtered([['AAPL', 'Apple Inc.', 1], ['MSFT', 'Microsoft', 2]], 'micro').map(r => r[0]), ['MSFT']);
  const g = { id: 'x', title: 'X', cols: [{ label: 'Ticker' }, { label: 'Net, "bought"', kind: 'usds' }], rows: [['A', 5], ['B', -7], ['C,D', null]], sort: { j: 1, dir: 'asc' }, q: '' };
  assert.equal(M.csv(g.cols, M.shown(g)), 'Ticker,"Net, ""bought"""\r\nB,-7\r\nA,5\r\n"C,D",\r\n', 'the file holds the figures themselves, in the order shown');
});

test('a card shows a few rows and opens its whole list, with a count, a search box, a file and a sort button on every heading', () => {
  const g = M.institutionsLists(H)[0];
  assert.equal(g.title, 'Bought most');
  assert.equal(g.rows.length, 12);
  const shut = M.gridHtml(g);
  assert.equal((shut.match(/<tr>/g) || []).length, 1 + M.SHORT, 'the heading row and the first rows');
  assert.ok(shut.includes('12 names') && shut.includes('view all') && shut.includes('aria-expanded="false"'));
  assert.ok(!shut.includes('data-im-q='), 'no search box until the list is opened');
  assert.ok(shut.includes('data-jh-nosort'), 'the site-wide sorter leaves this table to its own buttons');
  const open = M.gridHtml(Object.assign({}, g, { open: true }));
  assert.equal((open.match(/<tr>/g) || []).length, 13, 'every row');
  assert.ok(open.includes('data-im-q="i-bought"') && open.includes('data-im-csv="i-bought"') && open.includes('show fewer') && open.includes('Download as a file'));
  assert.equal((open.match(/data-im-sort="i-bought"/g) || []).length, g.cols.length, 'a sort button on every heading');
  assert.equal((open.match(/aria-sort="descending"/g) || []).length, 1);
  assert.ok(/<th class="r" aria-sort="descending"[^>]*><button[^>]*>Net bought ▼/.test(open), 'the ranked column says which way it is sorted');
  const up = M.gridHtml(Object.assign({}, g, { open: true, sort: { j: g.sort.j, dir: 'asc' } }));
  assert.ok(up.indexOf('>B11<') < up.indexOf('>B0<'), 'the other way round');
  const none = M.gridHtml(Object.assign({}, g, { open: true, q: 'nothing like this' }));
  assert.ok(none.includes('Nothing matches.') && none.includes('0 of 12 names'));
  const many = { id: 'm', title: 'Many', cols: [{ label: 'N', kind: 'int' }], rows: Array.from({ length: M.PAGE + 30 }, (_, i) => [i]), sort: { j: 0, dir: 'desc' }, open: true };
  assert.ok(M.gridHtml(many).includes('Show 30 more of ' + (M.PAGE + 30).toLocaleString('en-US')), 'a long list is drawn a page at a time and says how much is left');
  assert.equal(M.gridHtml(Object.assign({}, g, { rows: [] })).includes('None this period.'), true);
});

test('the column a list is ranked by stands right after the name, and a link column still finds its key', () => {
  const g = M.institutionsLists(H).find(x => x.id === 'i-new');
  assert.deepEqual(g.cols.slice(0, 3).map(c => c.label), ['Ticker', 'Name', 'New']);
  assert.equal(g.sort.j, 2);
  assert.equal(g.rows[0][2], 77);
  const L = M.lead([{ label: 'a' }, { label: 'b' }, { label: 'c' }, { label: 'd', open: 'm', key: 4 }, { label: 'e' }], [[1, 2, 3, 4, 5]], 3, 2);
  assert.deepEqual(L.rows, [[1, 2, 4, 3, 5]]);
  assert.equal(L.cols[2].key, 4, 'the key column did not move');
  const down = M.institutionsLists(H).find(x => x.id === 'i-down');
  assert.equal(down.cols[2].label, 'Holders change');
  assert.equal(down.rows[0][2], -15);
  assert.equal(down.sort.dir, 'asc');
});

test('the institutions page: the quarter, the totals, sectors as bought and sold, every board, the moves, the managers, the notes', () => {
  const html = M.institutionsHtml(H), t = text(html);
  assert.ok(t.includes('Q2 2026 (holdings as of Jun 30, 2026) against Q1 2026') && t.includes('8,857 managers filed, 8,455 in both quarters'));
  for (const s of ['$74.97T', '$5.97T', '$5.24T', '+$729B', '$865B · $133B']) assert.ok(t.includes(s), s);
  for (const title of ['Sectors', 'Industries', 'Bought most', 'Sold most', 'Most new positions', 'Most closed positions', 'Holders rising', 'Holders falling', 'ETFs institutions bought', 'ETFs institutions sold',
    'Held by the most managers', 'Largest positions of all managers together', 'Largest buys', 'Largest sales', 'Largest managers', 'Most shares under puts', 'Most shares under calls', 'New listings', 'Gone']) {
    assert.ok(html.includes('>' + title + ' <span class="im-n">'), title);
  }
  assert.ok(html.includes('data-im-load="i-all"') && html.includes('id="im-slot-i-all"') && html.includes('data-im-load="i-allm"'), 'the whole tables are one click away');
  assert.ok(html.includes('data-im-open="t:AAA"') && html.includes('data-im-open="m:111"'), 'a ticker and a manager open their own sheets');
  assert.ok(t.includes('5,004 rows whose value and share count disagree') && t.includes('43 share splits') && t.includes('99.73% of the dollars held are named by ticker'));
  assert.ok(t.includes('Quarters on file: Q1 2026 (8,871), Q2 2026 (8,857)'));
  assert.ok(t.includes('Big Manager LLC') && t.includes('AAA +$400M') && t.includes('BBB ' + MINUS + '$300M'), 'a manager row names its largest buy and sale');
  assert.ok(text(M.institutionsHtml(null)).includes('not on file yet'));
});

test('money in is solid, money out is hatched, and no figure is written in a series colour', () => {
  const svg = M.pairBars([{ label: 'Technology', in: 1.7e12, out: 1.5e12 }, { label: 'Energy', in: 2e11, out: 2.4e11 }], 'h1');
  assert.ok(svg.includes('<pattern id="h1"') && (svg.match(/fill="url\(#h1\)"/g) || []).length === 2, 'what was sold is hatched');
  assert.equal((svg.match(new RegExp('fill="' + M.IN + '"', 'g')) || []).length, 2, 'what was bought is solid');
  assert.ok(svg.includes('>sold<') && svg.includes('>bought<') && svg.includes('<title>Technology: bought $1.70T, sold $1.50T'));
  const signed = M.signedBars([{ label: 'Equity', v: 41.6e9 }, { label: 'Commodities', v: -2.6e9 }], 'h2');
  assert.ok(signed.includes('fill="url(#h2)"') && signed.includes('fill="' + M.IN + '"') && signed.includes('>money out<') && signed.includes('>money in<'));
  const cols = M.columns([{ x: 'Nov 24', v: 5e8 }, { x: 'Nov 25', v: -1.2e8 }], 'h3');
  assert.ok(cols.includes('fill="url(#h3)"') && cols.includes(MINUS + '$120M'));
  for (const pic of [svg, signed, cols]) {
    for (const m of pic.matchAll(/<text[^>]*fill="([^"]+)"/g)) assert.ok(m[1] !== M.IN && m[1] !== M.OUT, 'text wears an ink colour: ' + m[1]);
    assert.ok(!/NaN|undefined/.test(pic));
  }
  assert.equal(M.pairBars([], 'x'), '');
  assert.equal(M.signedBars([{ label: 'a', v: 0 }], 'x'), '');
  assert.ok(M.signedBars([{ label: 'A very long category name that will not fit', v: 1 }], 'x', null, 250).includes('A very long category name that will…'), 'a long label is cut with an ellipsis, never run into the bars');
});

test('a ticker sheet: who holds it, who bought and sold, its quarters, the funds that hold it', () => {
  const docs = { 'data/institutions/t/AAA.json': T, 'data/etf-universe/s/AAA.json': S, 'data/etf-universe/f/AAA.json': null };
  const html = M.sheetHtml({ kind: 't', id: 'AAA' }, docs), t = text(html);
  assert.ok(t.includes('AAA Alpha Inc. · Semiconductors') && html.includes('href="/chart.html?s=AAA"') && html.includes('data-im-chart="AAA"'));
  for (const s of ['6,106', '+106 against Q1 2026', '$2.81T', '66.7% of shares out', '+$16.4B', 'bought $81.9B, sold $65.5B', '98 · 84', '2,461 · 2,855', '157M · 188M']) assert.ok(t.includes(s), s);
  assert.ok(html.includes('Managers holding it, quarter by quarter') && html.includes('<title>Q4 2025: 5,893 managers'));
  for (const title of ['Largest holders', 'Largest buyers', 'Largest sellers', 'Funds holding it']) assert.ok(html.includes('>' + title + ' <span class="im-n">'), title);
  assert.ok(html.includes('data-im-open="m:111"') && html.includes('data-im-open="f:VVV"'), 'a holder opens the manager, a fund opens the fund');
  assert.ok(t.includes('832') && t.includes('15.19%') && t.includes('held by US-listed funds'));
  assert.ok(text(M.sheetHtml({ kind: 't', id: 'QQQQ' }, { 'data/institutions/t/QQQQ.json': null, 'data/etf-universe/s/QQQQ.json': null, 'data/etf-universe/f/QQQQ.json': null })).includes('No 13F manager reports QQQQ and no US-listed fund lists it'));
  assert.ok(text(M.sheetHtml({ kind: 't', id: 'AAA' }, {})).includes('Reading AAA'), 'while the documents are on their way');
  const life = M.tickerTiles(Object.assign({}, T, { life: 'new listing' }));
  assert.ok(text(life).includes('New listing') && text(life).includes('not counted as buying or selling'));
});

test('a fund sheet: its flows day by day, its holdings, what it bought and sold, and the institutions that hold the fund', () => {
  const docs = { 'data/institutions/t/VVV.json': null, 'data/etf-universe/s/VVV.json': null, 'data/etf-universe/f/VVV.json': F };
  const html = M.sheetHtml({ kind: 't', id: 'VVV' }, docs), t = text(html);
  assert.ok(t.includes('The fund · flows and holdings Issuer A · Equity · Size and Style · Large Cap'));
  for (const s of ['$100B', '+$2.80B', '+$14.0B', '+14.00% of assets', '+$42.0B', '4 days in', "source: the issuer's own shares outstanding"]) assert.ok(t.includes(s), s);
  assert.ok(html.includes('Daily flow, last 3 reported days') && html.includes('fill="url(#im-h-fs)"'), 'the day money left is hatched');
  assert.ok(t.includes('Nov 4, 2026: share split 4 for 1 taken out'));
  for (const title of ['Holdings', 'What it bought and sold', 'Day by day']) assert.ok(html.includes('>' + title + ' <span class="im-n">'), title);
  assert.ok(t.includes('the largest 2 of 509, as of Nov 27, 2026 · iShares fund download') && t.includes('between its holdings of Nov 25, 2026 and Nov 27, 2026'));
  assert.ok(t.includes('No 13F manager reports VVV under this ticker.'));
  assert.equal(M.sourceWord('etfg'), "ETF Global's daily file");
  assert.equal(M.sourceWord('fmp'), "an estimate from FMP's shares");
  assert.equal(M.sourceWord('copy'), "the issuer's own net assets, as FMP carries them");
});

test('a manager sheet: its book, what it bought and sold, and sectors', () => {
  const html = M.sheetHtml({ kind: 'm', id: '111' }, { 'data/institutions/m/111.json': MG }), t = text(html);
  assert.ok(t.includes('Big Manager LLC 13F manager · Q2 2026, filed Aug 14, 2026'));
  for (const s of ['$299B', '29 positions', '$19.0B', '$4.00B', '+$15.0B', '1 · 1', '7 · 6']) assert.ok(t.includes(s), s);
  for (const title of ['Largest positions', 'Largest buys', 'Largest sales']) assert.ok(html.includes('>' + title + ' <span class="im-n">'), title);
  assert.ok(html.includes('data-im-open="t:AAA"') && html.includes('Its book by sector'));
  assert.ok(text(M.sheetHtml({ kind: 'm', id: '999' }, { 'data/institutions/m/999.json': null })).includes('has no page of its own'));
});

test('the flows page: totals, sources, classes and categories, every board, issuers, and a window nobody has a reading for is a dash', () => {
  const html = M.flowsHtml(U), t = text(html);
  assert.ok(t.includes('As of Nov 27, 2026 · 7,224 funds with a current reading of 7,345 US-listed'));
  for (const s of ['$18.07T of assets', '+$13.3B', '+$48.4B', '1,633 funds in, 1,398 out', '+$211B', '1,296 funds', '$7.36T of assets', '4,573 · 1,476']) assert.ok(t.includes(s), s);
  for (const title of ['Asset classes', 'Categories', 'What the funds focus on', 'Largest inflows, 1 day', 'Largest outflows, 1 day', 'Largest inflows, 5 days', 'Largest outflows, 5 days', 'Largest inflows, 20 days', 'Largest outflows, 20 days',
    "Largest inflows against the fund's size, 5 days", "Largest outflows against the fund's size, 5 days", 'Longest runs of money in', 'Longest runs of money out', 'Largest funds', 'Issuers', 'Regions', 'Leveraged and unleveraged', 'Active and passive']) {
    assert.ok(html.includes('>' + title.replace(/'/g, '&#39;') + ' <span class="im-n">'), title);
  }
  assert.ok(html.includes('data-im-load="f-all"') && html.includes('data-im-open="f:VVV"'));
  const cls = M.fundGroup('f-cls', 'Asset classes', '', U.by.asset_class, 'classes');
  const nc = cls.rows.find(r => r[0] === 'Not classified');
  assert.deepEqual(nc.slice(3, 8), [null, null, null, null, null]);
  assert.ok(M.gridHtml(cls).includes('<td class="r">' + DASH + '</td>'), 'no reading is a dash, not $0');
  assert.ok(!html.includes('<title>Not classified'), 'the picture leaves out what has no class');
  assert.ok(t.includes('31 share splits were taken out') && t.includes('96 days whose flow exceeded 60%') && t.includes('9 round trips of shares created and redeemed again within days (heartbeat trades)'));
  assert.ok(t.includes('150 funds from iShares fund download') && t.includes('706 funds from no source'));
  const five = M.flowLists(U).find(g => g.id === 'f-in5');
  assert.deepEqual(five.cols.slice(0, 3).map(c => c.label), ['Fund', 'Name', '5 days']);
  assert.equal(five.rows.length, 11);
  assert.ok(text(M.flowsHtml(null)).includes('not on file yet'));
  // funds read from the issuers' net assets at FMP (when ETF Global's feed has stopped) have a tile of their own, beside the others; none read so, no tile
  assert.ok(!t.includes("From issuers' net assets"));
  const later = JSON.parse(JSON.stringify(U));
  later.sources.funds.copy = 3210;
  later.sources.aum_usd.copy = 3.4e12;
  const lt = text(M.flowsHtml(later));
  assert.ok(lt.includes("From issuers' net assets 3,210 funds $3.40T of assets, as FMP carries them") && lt.includes('From ETF Global · estimated') && lt.includes("From issuers' own figures"));
});

test('the look-through page: what the funds\' flows make them buy and sell, stock by stock', () => {
  const html = M.lookHtml(U), t = text(html);
  for (const title of ["Stocks funds' inflows are buying", "Stocks funds' outflows are selling", 'Bought hardest against their size', 'Sold hardest against their size', 'Stocks funds own most of']) {
    assert.ok(html.includes('>' + title.replace(/'/g, '&#39;') + ' <span class="im-n">'), title);
  }
  assert.ok(t.includes("each unleveraged fund's flow times its weight in a stock") && html.includes('data-im-load="l-all"') && html.includes('data-im-open="t:AAA"'));
  assert.ok(html.includes('<title>AAA Alpha Inc.: +$3.90B') && html.includes('<title>BBB Beta Corp: ' + MINUS + '$170M'));
  const bp = M.lookLists(U).find(g => g.id === 'l-bb');
  assert.equal(M.cell(bp.cols[2].kind, bp.rows[0][2])[0], '+7.5 bp');
});

test('the whole tables are read column by name, so a new column in a document moves nothing', () => {
  const sdoc = { period: '2026-06-30', prior: '2026-03-31', columns: ['extra', 't', 'n', 'sec', 'ind', 'etf', 'h', 'hb', 'new', 'closed', 'add', 'cut', 'flat', 'first', 'sh', 'shb', 'net_sh', 'net', 'buy', 'sell', 'val', 'px', 'out', 'puts', 'calls', 'split', 'life'],
    rows: [['x', 'AAA', 'Alpha Inc.', 'Technology', 'Semiconductors', false, 100, 90, 12, 2, 40, 30, 16, 1, 5e8, 4.8e8, 2e7, 5e9, 6e9, 1e9, 9e10, 180.5, 61.2, 3e6, 4e6, 4, null]] };
  const g = M.allStocks(sdoc);
  assert.equal(g.open, true);
  assert.equal(g.rows[0].length, g.cols.length);
  assert.deepEqual(g.rows[0].slice(0, 7), ['AAA', 'Alpha Inc.', 5e9, 6e9, 1e9, 100, 10]);
  assert.equal(g.rows[0][g.cols.length - 1], 'split 4');
  const mdoc = { paged: 3000, columns: ['cik', 'name', 'value', 'n', 'bought', 'sold', 'net', 'new', 'closed', 'added', 'cut', 'filed', 'comparable', 'amended', 'thousands', 'top_buy', 'top_sell', 'top_pos'],
    rows: [[111, 'Big Manager LLC', 6.7e12, 5453, 1.9e11, 8e10, 1.1e11, 195, 138, 3424, 1247, '2026-08-07', true, false, false, ['MRVL', 6.5e9], ['INTC', -2.9e9], ['NVDA', 3.9e11]]] };
  const gm = M.allManagers(mdoc);
  assert.equal(gm.rows[0][0], 'Big Manager LLC');
  assert.equal(gm.rows[0][gm.cols[0].key], 111, 'the manager link carries the CIK');
  assert.ok(gm.sub.includes('3,000 largest'));
  const fdoc = { as_of: '2026-11-27', columns: ['t', 'name', 'issuer', 'cls', 'cat', 'focus', 'region', 'lev', 'active', 'aum', 'nav', 'shares', 'as_of', 'src', 'current', 'w1', 'w5', 'w20', 'w60', 'p5', 'p20', 'run', 'days', 'n_hold', 'inception', 'fee'],
    rows: [['VVV', 'Big Index ETF', 'Issuer A', 'Equity', 'Size and Style', 'Large Cap', 'North America', false, false, 1.03e12, 658.8, 1.57e9, '2026-11-25', 'etfg', true, 1.9e9, 1.44e10, 4.4e10, null, 1.396, 4.267, 18, 40, 517, '2010-09-07', 0.03]] };
  const gf = M.allFunds(fdoc);
  assert.deepEqual(gf.rows[0].slice(0, 9), ['VVV', 'Big Index ETF', 'Issuer A', 'Equity', 1.9e9, 1.44e10, 4.4e10, 1.396, 1.03e12]);
  assert.equal(gf.rows[0].length, gf.cols.length);
  assert.equal(gf.rows[0][12], null, 'a document from before the note column still reads');
  const noted = M.allFunds({ as_of: '2026-11-27', columns: fdoc.columns.concat(['note']), rows: [fdoc.rows[0].concat(['Nov 24 created and redeemed again'])] });
  assert.equal(noted.cols[12].label, 'Note');
  assert.equal(noted.rows[0][12], 'Nov 24 created and redeemed again');
  assert.equal(noted.rows[0][13], null, 'and the columns after it keep their places');
  const ldoc = { as_of: '2026-11-27', columns: ['t', 'n', 'sec', 'ind', 'etf', 'funds', 'sh', 'val', 'out', 'lt1', 'lt5', 'lt20', 'lt5_bp', 'cap'], rows: [['AAA', 'Alpha Inc.', 'Technology', 'Semiconductors', false, 832, 2.2e9, 7.7e11, 15.19, 6.8e8, 3.65e9, 1.26e10, 7.01, 5.2e12]] };
  const gl = M.allLook(ldoc);
  assert.deepEqual(gl.rows[0].slice(0, 8), ['AAA', 'Alpha Inc.', 3.65e9, 6.8e8, 1.26e10, 7.01, 832, 15.19]);
  assert.equal(gl.rows[0].length, gl.cols.length);
});

test('an address can ask for a stock or a fund, in this desk\'s words or the site\'s; a cache stamp is not a ticker', () => {
  assert.equal(M.askedSymbol({ t: 'nvda' }), 'NVDA');
  assert.equal(M.askedSymbol({ f: 'IVV' }), 'IVV');
  assert.equal(M.askedSymbol({ ticker: 'brk-b' }), 'BRK-B');
  assert.equal(M.askedSymbol({ s: 'SPY' }), 'SPY');
  assert.equal(M.askedSymbol({ t: '1764480385000' }), null, 'a link that stamps ?t=<time> opens the desk, not a sheet for a number');
  assert.equal(M.askedSymbol({ t: '1764480385000', s: 'AAPL' }), 'AAPL');
  assert.equal(M.askedSymbol({ t: '7203' }), '7203', 'a short number can be a ticker');
  assert.equal(M.askedSymbol({ t: '<script>' }), null);
  assert.equal(M.askedSymbol({}), null);
});

test('the page: one script of its own, the ticker box, the desk block left to its own numbering, and the site\'s scripts', () => {
  assert.ok(/<script src="\/jh-institutional-money\.js\?v=\d{8}[a-z]"><\/script>/.test(PAGE) && PAGE.includes('window.JHInstitutionalMoney.mount(window)'));
  assert.ok(PAGE.includes('<form id="im-find" data-jh-chrome="1"') && PAGE.includes('id="im-ticker"') && PAGE.includes('<div id="im-view" data-jh-chrome="1">'));
  for (const s of ['/jh-nav-drawer.js', '/jh-page-ai.js', '/sidebar.js']) assert.ok(PAGE.includes('src="' + s + '"'), s);
  for (const href of ['/13f.html', '/inflows-outflows.html', '/global-flow-desk.html', '/who-buys.html', '/hf-crowding.html', '/smart-money-footprints.html', '/etf-holdings-desk.html', '/leaders.html', '/chart.html']) {
    assert.ok(PAGE.includes('href="' + href + '"'), href);
    assert.ok(fs.existsSync(path.join(ROOT, href.slice(1))), href + ' is a page of the site');
  }
  for (const key of ['data/institutions.json', 'data/institutions/stocks.json', 'data/institutions/managers.json', 'data/etf-universe.json', 'data/etf-universe/funds.json', 'data/etf-universe/stocks.json']) {
    assert.ok(SRC.includes('"' + key + '"'), key + ' is named whole, so the page\'s documents can be traced to the engines that write them');
  }
  assert.ok(SRC.includes('jh-reskin-skip'), 'the script is served as written: its colours are measurements');
  assert.ok(!/https?:\/\/(?!www\.w3\.org)/.test(SRC), 'the page reads the warehouse, never a provider');
  assert.ok(!/cusip|isin\b/i.test(SRC.replace(/same_security_new_cusip/g, '')), 'no identifier is asked for or shown');
  assert.ok(SRC.includes('"/chart.html?s="') || SRC.includes("'/chart.html?s='") || SRC.includes('href="/chart.html?s='), 'a ticker opens on the chart');
  assert.ok(SRC.includes('win.top.jhOpenSymbol'), 'inside the chart\'s overlay the chart itself changes symbol');
  for (const href of ['/13f.html', '/short-interest-research.html', '/why.html']) assert.ok(fs.existsSync(path.join(ROOT, href.slice(1))), href);
});
