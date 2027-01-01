// What each figure of a stock is called, how it is said and which way is good (data/moves/stocks.json, from mv_stocks.py). Pure, tested
// in test/markets.test.mjs.
import { money } from './marks.js';

export const STOCKS = 'data/moves/stocks.json', FUNDS = 'data/moves/funds.json', ECON = 'data/moves/economies.json';
export const SPAN = [['d', 'A day', '1D'], ['w', 'A week', '1W'], ['m', 'A month', '1M'], ['q', '3 months', '3M'], ['h', '6 months', '6M'], ['y', 'A year', '1Y']];
// n name, c name on a button, u unit, side 1 = more is good, -1 = more is bad, low = the lowest stand first, two false = no bar from the middle
export const META = {
  ...Object.fromEntries(SPAN.map(([k, n]) => [k, { n, c: 'Returns', u: '%+', side: 1 }])),
  fpe: { n: 'Price to next year’s earnings', c: 'Forward P/E', u: '×', low: true, two: false, say: 'What analysts expect it to earn', note: 'Price against the earnings analysts expect. Companies that lose money have none.' },
  pe: { n: 'Price to earnings', c: 'P/E', u: '×', low: true, two: false, say: 'Of the last twelve months', note: 'Price against the earnings of the last twelve months. Companies that lose money have none.' },
  dy: { n: 'Dividend yield', c: 'Dividends', u: '%', two: false, note: 'The dividends of a year against the price.' },
  bb: { n: 'Shares bought back in a year', c: 'Buybacks', u: '%', two: false, note: 'What the company spent on its own shares in a year, against its market value.' },
  fcf: { n: 'Free cash against the price', c: 'Free cash', u: '%', side: 1, note: 'The cash left after all spending in a year, against the market value. Banks and insurers are left out: their cash is their customers’ money.' },
  rev: { n: 'Sales on a year', c: 'Sales growth', u: '%+', side: 1 },
  eps: { n: 'Earnings on a year', c: 'Earnings growth', u: '%+', side: 1, note: 'Earnings a share on a year. Left out where there was next to nothing to grow from.' },
  nm: { n: 'Kept of each dollar sold', c: 'Profit margin', u: '%', side: 1, note: 'The profit left of each dollar sold.' },
  roe: { n: 'Return on equity', c: 'Return on equity', u: '%', side: 1, note: 'Profit against what shareholders put in and left in. Companies with next to no equity are left out.' },
  short: { n: 'Sold short', c: 'Sold short', u: '%', two: false, say: 'Of the shares that trade', note: 'Shares borrowed and sold by those who bet on a fall, against all shares that trade.' },
  days: { n: 'Days to buy the short shares back', c: 'Days to cover', u: 'd', two: false, note: 'How many ordinary days of trading it would take to buy back every share sold short.' },
  up: { n: 'Analysts’ price target', c: 'Price targets', u: '%+', side: 1, say: 'Against today’s price', note: 'How far the analysts’ average price target stands above the price. Targets follow prices more often than they lead them.' },
  votes: { n: 'Upgrades less downgrades', c: 'Upgrades', u: 'n', side: 1, sum: true, say: 'In thirty days' },
  beat: { n: 'Quarters in a row above forecasts', c: 'Earnings beats', u: 'q', two: false, note: 'How many quarters in a row earnings came in above the forecast.' },
  last: { n: 'Last earnings against forecasts', c: 'Last surprise', u: '%+', side: 1 },
  ins: { n: 'Insiders, bought less sold', c: 'Insiders', u: '$', side: 1, sum: true, say: 'In ninety days', note: 'What officers, directors and large holders bought less what they sold in ninety days. Selling is normal, buying is the rarer sign. Shares moved inside a family or a group are left out.' },
  hold: { n: 'Managers who hold it', c: 'Managers', u: '%+', side: 1, say: 'On the quarter', note: 'Change in the number of large managers who report owning it, on the last quarter.' },
  line: { n: 'Against its 200-day line', c: '200-day line', u: '%+', side: 1, note: 'How far the price stands from its average of the last 200 days.' },
};
export const LIST = ['d', 'fpe', 'pe', 'dy', 'bb', 'rev', 'eps', 'nm', 'fcf', 'roe', 'short', 'days', 'up', 'votes', 'beat', 'last', 'ins', 'hold', 'line'];
export const GROUPS = [['What it costs', ['fpe', 'pe', 'dy', 'bb', 'fcf']], ['How the company does', ['rev', 'eps', 'nm', 'roe', 'beat', 'last']], ['What analysts say', ['up', 'votes']], ['Who bets on it', ['ins', 'hold', 'short', 'days', 'line']]];
export function say(k, v) {
  if (typeof v !== 'number' || !isFinite(v)) return '–';
  const u = META[k].u, a = Math.abs(v), s = v < 0 ? '−' : '', f = (d) => a.toLocaleString('en-US', { minimumFractionDigits: d, maximumFractionDigits: d });
  return u === '$' ? (Math.abs(v) < 0.05 ? 'none' : money(v)) : u === '×' ? `${s}${f(1)}×` : u === '%' ? `${s}${f(a < 10 && k === 'dy' ? 2 : 1)}%` : u === '%+' ? `${s || (v > 0 ? '+' : '')}${f(a >= 1000 ? 0 : 1)}%` : u === 'd' ? `${f(1)} days` : u === 'q' ? (v === 1 ? '1 quarter' : v >= 7 ? '7 or more' : `${f(0)} quarters`) : `${s || (v > 0 ? '+' : '')}${f(0)}`;
}
export const hue = (k, v) => { const x = META[k].side; return !x || typeof v !== 'number' || Math.abs(v) < 0.05 ? '' : v > 0 === x > 0 ? 'up' : 'dn'; };
export const stock = (d, r) => Object.fromEntries(d.cols.map((c, i) => [c, r[6 + i]]));
export const middle = (d, k) => d.mid[d.cols.indexOf(k)];
// The S&P 500's own figure where the whole index has one, otherwise the stock in the middle.
export const index = (d, k) => (d.whole[k] != null ? { v: d.whole[k], sub: SPAN.some((x) => x[0] === k) ? 'The index' : 'All its companies together' } : { v: middle(d, k), sub: 'The stock in the middle' });
/* the world's economies */
export const LAND = {
  gdp: { n: 'Economic growth', c: 'Growth', u: '%+', say: 'Output on a year', side: 1 }, cpi: { n: 'Inflation', c: 'Inflation', u: '%', say: 'Consumer prices on a year', low: true },
  rate: { n: 'Central bank rate', c: 'Central bank rate', u: '%', say: 'What its central bank charges' }, real: { n: 'Rate after inflation', c: 'Rate after inflation', u: '%+', say: 'The central bank rate less inflation' },
  y10: { n: '10-year yield', c: '10-year yield', u: '%', say: 'What its government pays to borrow for ten years' }, un: { n: 'Unemployment', c: 'Unemployment', u: '%', say: 'Share of those who want work', low: true },
  cli: { n: 'Leading index', c: 'Leading index', u: 'i', say: '100 is its long-run usual; it tends to turn before the economy', side: 1 }, cons: { n: 'Consumer mood', c: 'Consumer mood', u: 'r', say: 'Of 100 months since 2001, how many were gloomier', side: 1 },
};
export function land(k, v) { if (typeof v !== 'number') return '–'; const u = LAND[k].u, a = Math.abs(v), s = v < 0 ? '−' : ''; return u === 'i' ? v.toFixed(1) : u === 'r' ? `${Math.round(v)} of 100` : `${s || (u === '%+' && v > 0 ? '+' : '')}${a.toFixed(k === 'rate' || k === 'y10' ? 2 : 1)}%`; }
export const quarter = (q) => (q ? `${['first', 'second', 'third', 'last'][q.slice(-1) - 1]} quarter of ${q.slice(0, 4)}` : '');
// The second line of a country: what its figure was a year ago, or since when it stands.
export const beside = (k, r) => (k === 'cpi' && typeof r.cpw === 'number' ? `${land('cpi', r.cpw)} a year before` : k === 'rate' ? (r.eur ? 'European Central Bank' : typeof r.rw === 'number' ? (r.rw === r.rate ? 'Same as a year ago' : `${land('rate', r.rw)} a year ago`) : '') : k === 'cli' && typeof r.clp === 'number' ? (r.cli > r.clp ? 'Rising' : r.cli < r.clp ? 'Falling' : 'Flat') : k === 'un' && typeof r.und === 'number' ? (Math.abs(r.und) < 0.05 ? 'No change in three months' : `${r.und > 0 ? 'Up' : 'Down'} ${Math.abs(r.und).toFixed(1)} in three months`) : '');
// The map: growth, rates after inflation and the two moods from red to green, the rest from dark to gold by where a country stands among all.
const mix = (c, a) => `rgb(${[30, 36, 52].map((x, i) => Math.round(x + (c[i] - x) * a)).join(',')})`;
export function shade(k, v, of) {
  if (typeof v !== 'number') return null;
  if (k === 'gdp') return mix(v >= 0 ? [18, 176, 108] : [226, 48, 78], 0.25 + 0.75 * Math.min(1, Math.abs(v) / 5));
  if (k === 'cli') return mix(v >= 100 ? [18, 176, 108] : [226, 48, 78], 0.25 + 0.75 * Math.min(1, Math.abs(v - 100) / 2));
  return mix([255, 193, 69], 0.08 + 0.87 * (of.filter((x) => x < v).length / Math.max(1, of.length - 1)));
}
