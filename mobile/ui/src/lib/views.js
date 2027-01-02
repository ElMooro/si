// What each engine of the system says about one ticker today (data/ticker-views/<letter>.json, from justhodl-ticker-views), in plain
// sentences, each beside how that engine did in its own test. Pure, tested in test/views.test.mjs.
export const INDEX = 'data/ticker-views/index.json';
export const shard = (t) => { const c = String(t || '').charAt(0).toUpperCase(); return `data/ticker-views/${c >= 'A' && c <= 'Z' ? c : '_'}.json`; };
const n = (v, d = 0) => (typeof v === 'number' && isFinite(v) ? v.toFixed(d).replace('-', '−') : '–');
const NAME = { pick: 'Picking models', score: 'Combined score', drift: 'Last earnings', sell: 'Sell rules', boom: 'Its industry', best: 'Best trades', rb: 'Regime board', finder: 'Opportunity finder', ideas: 'Asset picker', explosive: 'Explosiveness', hide: 'In a crisis', style: 'How it moves', rr: 'Next three months', etf: 'Held by ETFs' };
export const TEST = { edge: ['Passed its test', 'up'], risk: ['Cuts risk', 'up'], weak: ['Weak edge', ''], none: ['No edge in tests', ''], untested: ['Not tested', ''] };
const TRAP = { altman: 'a weak balance sheet', beneish: 'profits that may be dressed up', dd: 'a thin cushion against default' };
export function say(k, x) {
  switch (k) {
    case 'pick': return `Ranked ${x.rank} of ${x.of} in the S&P 500${x.traps && x.traps.length ? `. Warnings: ${x.traps.map((t) => TRAP[t] || t).join(', ')}` : ''}`;
    case 'score': return `${n(x.score)} of 100${x.read ? `, reads ${x.read}` : ''}`;
    case 'drift': return x.sue == null ? '' : `Earnings came in ${Math.abs(x.sue) < 0.5 ? 'about as expected' : x.sue > 0 ? (x.sue > 2 ? 'far above forecasts' : 'above forecasts') : x.sue < -2 ? 'far below forecasts' : 'below forecasts'}`;
    case 'sell': return `${x.v || 'No verdict'}${x.fire && x.fire.length ? `. ${x.fire.length} of its rules fired: ${x.fire.slice(0, 3).map((s) => s.replace(/^Chandelier stop.*$/, 'Three usual days’ swing under its high')).map((s, i) => (i ? s.charAt(0).toLowerCase() + s.slice(1) : s)).join(', ')}` : '. No rule fired'}`;
    case 'boom': return `${x.industry} ranks ${x.place} of ${x.of} industries`;
    case 'best': return 'On its list now';
    case 'rb': return 'On its list for this market';
    case 'finder': return `Fits one of its setups${x.p_target != null ? `, reaches its target ${n(x.p_target)} times in 100` : ''}`;
    case 'ideas': return 'Among its names';
    case 'explosive': return `${n(x.score)} of 100${x.now ? `, now in a ${String(x.now).replace(/ing$/, '')}` : ''}`;
    case 'hide': return x.score == null ? '' : x.score >= 100 ? `Fell ${n(x.score / 100, 1)} times as hard as the S&P 500` : `Fell ${n(100 - x.score)}% less than the S&P 500`;
    case 'style': return `${x.beta == null ? '' : `Swings ${n(x.beta, 1)} times the S&P 500. `}Deepest fall ${n(x.maxdd)}%`;
    case 'rr': return `Rose in ${n(100 * x.p_up3)} of 100 cases like this`;
    case 'etf': return `${n(x.pct, 1)}% of its shares, in ${x.n_funds || 'several'} ETFs`;
    default: return '';
  }
}
const RANK = { edge: 0, risk: 1, weak: 2, none: 3, untested: 4 };
// [{ k, name, text, lean, test, href }], what passed its own test first.
export function rows(index, v) {
  if (!v) return [];
  return Object.keys(NAME).filter((k) => v[k]).map((k) => { const t = ((index && index.tools) || {})[k] || {}; return { k, name: NAME[k], text: say(k, v[k]), lean: v[k].lean || 0, test: TEST[t.verdict] || null, href: t.href || '', title: t.title || NAME[k], r: RANK[t.verdict] ?? 5 }; }).filter((x) => x.text).sort((a, b) => a.r - b.r);
}
// How many lean each way, and how much of that is worth anything.
export function sum(v) {
  const s = (v && v._sum) || {}; if (!s.views) return '';
  const up = s.up_all || 0, dn = s.down_all || 0;
  return `${up} of its engines lean up and ${dn} lean down. ${s.proven ? `${s.proven} of them passed ${s.proven === 1 ? 'its' : 'their'} own test: ${s.up || 0} up, ${s.down || 0} down.` : 'None of them passed its own test, so read these as views, not forecasts.'}`;
}
const PEER = { 'P/E': ['Price to earnings', '×', -1], 'EV/EBITDA': ['Whole price to operating profit', '×', -1], 'P/S': ['Price to sales', '×', -1], 'FCF yield %': ['Free cash against the price', '%', 1], 'Gross margin %': ['Gross margin', '%', 1], 'Operating margin %': ['Operating margin', '%', 1], 'ROE %': ['Return on equity', '%', 1], 'Debt/equity': ['Debt to equity', '×', -1] };
// Against its industry: the figure, the peer in the middle, and whether it stands on the good side (1), the bad side (-1) or in between.
export const peers = (c) => (c && c.m ? c.m.filter((m) => PEER[m[0]] && m[1] != null && m[2] != null).map((m) => { const [name, u, good] = PEER[m[0]], f = (x) => n(x, u === '×' && Math.abs(x) < 10 ? 2 : 1) + u; return { name, v: f(m[1]), mid: f(m[2]), rank: m[3], side: m[3] == null ? 0 : good > 0 ? (m[3] >= 60 ? 1 : m[3] <= 40 ? -1 : 0) : m[3] <= 40 ? 1 : m[3] >= 60 ? -1 : 0 }; }) : []);
// The address of a comparison on the big page: each graph, measured from the same start.
export const together = (ids, span = '1y', own) => `/compare-graphs.html#${own ? 'y=own&' : ''}r=${span}&${ids.slice(0, 3).map((x) => 'g=' + encodeURIComponent(/^fred:/i.test(x) ? 'sr:FRED:' + x.slice(5) : (/^[a-z][a-z0-9-]*:/.test(x) ? 'sr:' : 'px:') + x)).join('&')}`;
