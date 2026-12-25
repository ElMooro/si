// The words on a move: what happened, how rare it was, and what the S&P 500 did after moves like it. Pure, tested in
// test/moves.test.mjs. The figures come from data/moves.json (aws/lambdas/justhodl-moves).
const FUND = { SPY: 'S&P 500 fund', VOO: 'S&P 500 fund', IVV: 'S&P 500 fund', QQQ: 'Nasdaq 100 fund', IWM: 'Small company fund', XLK: 'Technology fund', XLF: 'Financials fund', XLE: 'Energy fund', XLV: 'Health care fund', XLY: 'Consumer fund', XLP: 'Staples fund', XLI: 'Industrials fund', XLU: 'Utilities fund', XLB: 'Materials fund', XLC: 'Communications fund', XLRE: 'Real estate fund', SMH: 'Chip stock fund', SOXX: 'Chip stock fund', KRE: 'Regional bank fund', TLT: 'Long Treasury fund', IEF: '10-year Treasury fund', SHY: 'Short Treasury fund', SGOV: 'Treasury bill fund', BIL: 'Treasury bill fund', LQD: 'Company bond fund', HYG: 'Junk bond fund', JNK: 'Junk bond fund', AGG: 'US bond fund', TIP: 'Inflation bond fund', EMB: 'Emerging bond fund', EEM: 'Emerging markets fund', EFA: 'Developed markets fund', IEMG: 'Emerging markets fund', FXI: 'China large company fund', EWJ: 'Japan fund', EWZ: 'Brazil fund', INDA: 'India fund', GLD: 'Gold fund', IAU: 'Gold fund', SLV: 'Silver fund', GDX: 'Gold miner fund', USO: 'Oil fund', IBIT: 'Bitcoin fund', ETHA: 'Ether fund', ARKK: 'ARK Innovation fund' };
const SPAN = { day: 'in a day', week: 'in a week', month: 'in a month' };
const cut = (v, d) => (+v.toFixed(d)).toLocaleString('en-US', { maximumFractionDigits: d }).replace('-', '−');
const pc = (m) => (/MoM|YoY|QoQ|Rate|Goods Orders|Utilization/.test(m.name) ? '%' : '');
const sign = (v) => (v < 0 ? '−' : '+');
const date = (d, o) => new Date(d + 'T12:00:00Z').toLocaleDateString('en-US', { timeZone: 'UTC', ...o });
export const since = (d, from) => { const days = (Date.parse(from) - Date.parse(d)) / 864e5; return date(d, days < 300 ? { month: 'short', day: 'numeric' } : { month: 'short', year: 'numeric' }); };
export const dollars = (m) => { const a = Math.abs(m); return a >= 1000 ? `$${cut(a / 1000, a >= 20000 ? 0 : 1)} billion` : `$${cut(a, 0)} million`; };   // m = millions
const FEW = { 'CB Consumer Confidence': 'Consumer confidence', 'Non Defense Goods Orders Ex Air': 'Core capital goods orders' };
const plain = (n) => FEW[n] || n.replace(/\bMoM\b/, 'on the month').replace(/\bYoY\b/, 'on the year').replace(/\bQoQ\b/, 'on the quarter').replace(/^S&P Global /, '');

export const nameIn = (m, names = {}) => (m.grp === 'Flows' ? (FUND[m.sym] ? `${FUND[m.sym]}, ${m.sym}` : m.name) : m.grp === 'Releases' ? plain(m.name) : names[m.sym] || m.name);
// The size, as one short figure.
export function size(m) {
  if (m.span === 'record') return m.unit === 'bp' ? cut(m.x / 100, 2) + '%' : m.unit === '$bn' ? dollars(m.x * 1000) : m.x == null ? (m.up ? 'New high' : 'New low') : cut(m.x, 2);
  if (m.grp === 'Volume') return `${cut(m.x, m.x < 10 ? 1 : 0)} times`;
  if (m.grp === 'Flows') return `${m.note < 0 ? '−' : '+'}${dollars(m.note)}`;
  if (m.grp === 'Releases') return cut(m.est[0], 2) + pc(m);
  if (m.grp === 'Auctions') return cut(m.note.got, m.unit === '%' ? 0 : 2) + (m.unit === '%' ? '%' : '');
  if (m.unit === 'bp') return `${sign(m.x)}${cut(Math.abs(m.x) / 100, 2)} points`;
  if (m.unit === '$bn') return `${sign(m.x)}${dollars(m.x * 1000)}`;
  if (m.unit === 'thousand') return `${sign(m.x)}${cut(Math.abs(m.x), 0)} thousand`;
  if (m.unit === 'points') return `${sign(m.x)}${cut(Math.abs(m.x), 1)}`;
  return `${sign(m.x)}${cut(Math.abs(m.x), 1)}%`;
}
// What that figure is.
export function what(m) {
  if (m.span === 'record') return m.last ? `${m.up ? 'highest' : 'lowest'} since ${since(m.last, m.day)}` : `${m.up ? 'highest' : 'lowest'} since the record began in ${m.from}`;
  if (m.grp === 'Volume') return `the usual number of shares traded${m.note != null ? `, price ${sign(m.note)}${cut(Math.abs(m.note), 1)}%` : ''}`;
  if (m.grp === 'Flows') return `${m.up ? 'into' : 'out of'} the fund in a week, ${cut(Math.abs(m.x), 0)}% of it`;
  if (m.grp === 'Releases') return `expected ${cut(m.est[1], 2)}${pc(m)}`;
  if (m.grp === 'Auctions') return m.unit === '%' ? `left with the dealers, usually ${cut(m.note.usual, 0)}%` : `bids per dollar sold, usually ${cut(m.note.usual, 2)}`;
  return SPAN[m.span];
}
// How long it has been since it moved as much.
export function rare(m) {
  if (m.span === 'record') return `First time in ${m.one_in >= 2000 ? 'many' : 'at least three'} years`;
  const w = m.grp === 'Volume' ? 'Busiest day' : m.grp === 'Flows' ? (m.up ? 'Largest inflow' : 'Largest outflow') : m.grp === 'Releases' ? `Furthest ${m.up ? 'above' : 'below'} forecasts` : m.grp === 'Auctions' ? (m.tone < 0 ? 'Weakest demand' : 'Strongest demand') : m.up ? 'Biggest rise' : 'Biggest fall';
  if (m.last) return `${w} since ${since(m.last, m.day)}`;
  return m.grp === 'Flows' ? `${w} in its six-month record` : `${w} on record, since ${m.from}`;
}
// Never seen before in its record: then no odds are claimed, only that it is the largest of so many.
export const first = (m) => !m.last && m.span !== 'record' && m.one_in >= m.n * 0.9;
export const odds = (m) => { const n = m.one_in, r = n >= 1000 ? Math.round(n / 100) * 100 : n >= 100 ? Math.round(n / 10) * 10 : n; return r.toLocaleString('en-US'); };
export const unitOf = (m) => (m.grp === 'Releases' ? 'reports' : m.grp === 'Auctions' ? 'auctions' : /WALCL|TREAST|WRESBAL|WTREGEN|WLCFLPCL|NFCI|STLFSI4|ICSA|CCSA|MORTGAGE/.test(m.id) ? 'weeks' : 'days');
export function after(m) {
  const a = m.after || {};
  if (a.med == null) return { few: true, text: a.n ? `Only ${a.n} earlier ${a.n === 1 ? 'case' : 'cases'} in this record, too few to say what tends to follow.` : 'No earlier case in this record, so nothing to compare with.' };
  return { few: false, n: a.n, med: a.med, up: a.up, any: a.any_med, anyUp: a.any_up, holds: a.holds, text: a.holds ? `A clear difference from an ordinary month, and it held in both halves of ${a.n} cases. It is history, not a promise.` : `Not clearly different from an ordinary month, over ${a.n} cases since ${a.since}. Read it as history, not as a signal.` };
}
export function byDay(moves) { const m = new Map(); for (const x of moves || []) { if (!m.has(x.day)) m.set(x.day, []); m.get(x.day).push(x); } return [...m.entries()].sort((a, b) => (a[0] < b[0] ? 1 : -1)); }
export const dayName = (d, today) => { const n = Math.round((Date.parse(today) - Date.parse(d)) / 864e5); return n === 0 ? 'Today' : n === 1 ? 'Yesterday' : date(d, { weekday: 'long', month: 'short', day: 'numeric' }); };
// Markets now, each against its own usual day (data/top-band.json): the S&P 500 first, then the furthest from usual.
export const against = (band) => { const l = ((band && band.items) || []).filter((x) => x.z != null && x.sym && x.chg != null); return [...l.filter((x) => x.sym === '^GSPC'), ...l.filter((x) => x.sym !== '^GSPC').sort((a, b) => Math.abs(b.z) - Math.abs(a.z))]; };
export const mood = (l) => { const m = l.filter((x) => Math.abs(x.z) >= 2).length; return !l.length ? '' : m === 1 ? `${l.find((x) => Math.abs(x.z) >= 2).label} moved at least twice its usual day, the other ${l.length === 2 ? "market" : `${l.length - 1} markets`} did not` : m ? `${m} of ${l.length} markets moved at least twice their usual day` : Math.max(...l.map((x) => Math.abs(x.z))) < 1 ? 'A quiet day: no market moved more than usual' : 'Nothing out of the ordinary in the markets'; };
// The main markets now, live where a price is there, each beside what an ordinary day is for it (data/moves.json, "usual").
export const MAIN = ['^GSPC', '^IXIC', '^RUT', 'SMH', 'KRE', 'EEM', '^N225', '^HSI', 'TLT', 'HYG', '^TNX', 'DX-Y.NYB', 'GC=F', 'SI=F', 'CL=F', 'HG=F', 'BTC-USD'];
export function watching(doc, live) {
  const u = new Map(((doc && doc.usual) || []).map((x) => [x.sym, x]));
  return { items: MAIN.filter((s) => u.has(s)).map((sym) => { const x = u.get(sym), q = live && live.get(sym), chg = q ? (sym === '^TNX' ? q.chg : q.pct) : x.chg; return { id: sym, sym, label: x.name, chg, z: chg == null ? null : chg / x.sd }; }) };
}
export const chgText = (x, d = 2) => (x.chg == null ? '' : `${x.chg < 0 ? '−' : '+'}${Math.abs(x.chg).toFixed(x.sym === '^TNX' ? 2 : d)}${x.sym === '^TNX' ? '' : '%'}`);
