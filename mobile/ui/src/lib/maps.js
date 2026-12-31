// The heat maps' figures (data/moves/maps.json, from aws/lambdas/justhodl-moves/source/mv_maps.py). Pure, tested in test/screens.test.mjs.
export const DOC = 'data/moves/maps.json';
export const KINDS = [['stocks', 'S&P 500'], ['sectors', 'Sectors'], ['assets', 'All markets'], ['world', 'World'], ['themes', 'Themes'], ['crypto', 'Crypto']];
// A full colour is a big move for that span: 3% in a day, 60% in a year. Coins swing about twice as much as stocks.
const FULL = { '1D': 3, '1W': 6, '1M': 10, '3M': 20, '6M': 30, '1Y': 50 };
export const full = (id, span) => FULL[span] * (id === 'crypto' ? 2 : id === 'assets' ? 0.8 : 1);
export const SAID = { '1D': 'on the day', '1W': 'in a week', '1M': 'in a month', '3M': 'in three months', '6M': 'in six months', '1Y': 'in a year' };
export const tile = (m, r) => ({ sym: r[0], name: r[1], g: r[2], size: r[3], ch: Object.fromEntries(m.win.map((w, i) => [w, r[4 + i]])) });
export const tiles = (m) => m.t.map((r) => tile(m, r));
export const first = (m) => (m && m.first ? tile(m, m.first) : null);
export const groups = (l) => { const m = new Map(); for (const t of l) { if (!m.has(t.g)) m.set(t.g, []); m.get(t.g).push(t); } return [...m]; };
export const best = (l, span, n = 5) => { const s = l.filter((t) => t.ch[span] != null).sort((a, b) => b.ch[span] - a.ch[span]); return { up: s.slice(0, n).filter((t) => t.ch[span] > 0), down: s.slice(-n).reverse().filter((t) => t.ch[span] < 0) }; };
export const how = (l, span) => { const s = l.filter((t) => t.ch[span] != null), u = s.filter((t) => t.ch[span] > 0).length, d = s.filter((t) => t.ch[span] < 0).length; return { up: u, down: d, of: s.length }; };
const DAY = (d, o) => new Date(d + 'T12:00:00Z').toLocaleDateString('en-US', { timeZone: 'UTC', ...o });
export const close = (d) => (d ? DAY(d, { weekday: 'long', month: 'short', day: 'numeric' }) : '');
const SHORT = { 'Communication Services': 'Communications', 'Consumer Discretionary': 'Consumer', 'Consumer Staples': 'Staples' };
export const sector = (s) => SHORT[s] || s;
