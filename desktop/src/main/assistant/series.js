'use strict';
// Prices and official series the assistant reads through JustHodl's own data service: what they are called, and the plain statements
// ("facts") code works out from them: today, the change since, the high and low, a year's return, the value on a day. The model never
// does this arithmetic itself.
const { iso } = require('./numbers');
const DAY = 86400000, Y = (s, n, re, o = {}) => ({ src: 'y', id: s, n, re, unit: '', ...o }), F = (s, n, re, unit, o = {}) => ({ src: 'f', id: s, n, re, unit, ...o });
// re: how he may call it. unit: $ price, pts index, % a rate or yield (changes in points), pc a % reading, yoy = the year change of an index is what people mean
const LIST = [
  Y('^GSPC', 'S&P 500', /\bs ?& ?p(?: ?500)?\b|\bspx\b|\bsp ?500\b|\b(?:us |the )?stock market\b|\bstocks (?:lose|lost|fall|fell|do|did|gain|rise|rose|drop|crash|perform|return|make|made|have done|go)\b|\b(?:did|have|are|were) stocks\b|\bstocks (?:in|since|after) (?:19|20)\d\d/i, { unit: 'pts', chart: 'SPX' }), Y('^NDX', 'Nasdaq 100', /\bnasdaq(?: 100)?\b|\bndx\b/i, { unit: 'pts' }), Y('^DJI', 'Dow Jones', /\bdow(?: jones)?\b/i, { unit: 'pts' }), Y('^RUT', 'Russell 2000', /\brussell(?: 2000)?\b|\bsmall caps?\b/i, { unit: 'pts' }),
  Y('^VIX', 'VIX', /\bvix\b|\bvolatility index\b|\bfear index\b/i, { unit: 'pts' }), Y('^N225', 'Nikkei 225', /\bnikkei\b/i, { unit: 'pts' }), Y('^GDAXI', 'DAX', /\bdax\b/i, { unit: 'pts' }), Y('^HSI', 'Hang Seng', /\bhang seng\b/i, { unit: 'pts' }), Y('^FTSE', 'FTSE 100', /\bftse\b/i, { unit: 'pts' }),
  Y('GC=F', 'Gold', /\bgold\b(?!man| ?miners)/i, { unit: '$', chart: 'GC1!' }), Y('SI=F', 'Silver', /\bsilver\b/i, { unit: '$' }), Y('CL=F', 'WTI crude oil', /\b(?:crude|oil|wti)\b/i, { unit: '$' }), Y('BZ=F', 'Brent crude oil', /\bbrent\b/i, { unit: '$' }), Y('NG=F', 'Natural gas', /\bnat(?:ural)? ?gas\b/i, { unit: '$' }), Y('HG=F', 'Copper', /\bcopper\b/i, { unit: '$' }), Y('PL=F', 'Platinum', /\bplatinum\b/i, { unit: '$' }),
  Y('BTC-USD', 'Bitcoin', /\bbitcoin\b|\bbtc\b/i, { unit: '$', chart: 'BTCUSD' }), Y('ETH-USD', 'Ether', /\beth(?:er|ereum)?\b/i, { unit: '$' }), Y('SOL-USD', 'Solana', /\bsolana\b/i, { unit: '$' }), Y('XRP-USD', 'XRP', /\bxrp\b/i, { unit: '$' }),
  Y('DX-Y.NYB', 'Dollar index (DXY)', /\bdxy\b|\bdollar(?: index)?\b(?! ?(?:tree|general|shortage|swap|bill|liquid|fund))/i, { unit: 'pts', chart: 'DXY' }), Y('EURUSD=X', 'Euro against the dollar', /\beuro?\b(?! ?(?:area|zone|dollar))|\beur ?\/? ?usd\b/i, { unit: 'fx' }), Y('JPY=X', 'Dollar against the yen', /\byen\b|\busd ?\/? ?jpy\b/i, { unit: 'fx' }), Y('GBPUSD=X', 'Pound against the dollar', /\bpound\b|\bsterling\b|\bgbp\b/i, { unit: 'fx' }),
  F('DGS10', 'US 10-year Treasury yield', /\b(?:ten|10)[- ]?(?:year|yr|y)\b(?! ?(?:minus|average))|\bus10y\b|\btreasury yields?\b|\blong rates?\b/i, '%', { chart: 'US10Y' }), F('DGS2', 'US 2-year Treasury yield', /\b(?:two|2)[- ]?(?:year|yr|y)\b(?! ?(?:minus|average|ago))|\bus0?2y\b/i, '%'), F('DGS30', 'US 30-year Treasury yield', /\b(?:thirty|30)[- ]?(?:year|yr|y)\b(?! ?mortgage)|\bus30y\b/i, '%'), F('DGS3MO', 'US 3-month Treasury bill yield', /\b(?:three|3)[- ]?months? (?:bill|treasury|t-?bill|yield)|\bt-?bills?\b/i, '%'),
  F('T10Y2Y', 'Yield curve, 10-year minus 2-year', /\byield curve\b|\b2s ?10s\b|\bcurve invert\w*|\binver(?:ted|sion)\b/i, '%'), F('MORTGAGE30US', '30-year mortgage rate', /\bmortgage rates?\b|\b30[- ]?(?:year|yr) mortgage\b/i, '%'), F('SOFR', 'SOFR overnight repo rate', /\bsofr\b/i, '%'), F('DFEDTARU', "Fed's target rate, top of the range", /\bfed(?:eral)?(?: reserve)?(?:['’]?s)?(?: funds?)? (?:policy |target |interest )?rates?\b|\bpolicy rate\b/i, '%'),
  F('CPIAUCSL', 'US consumer prices (CPI)', /\bcpi\b|\b(?:us |headline )?inflation\b(?! expect)/i, 'yoy'), F('CPILFESL', 'US core consumer prices (core CPI)', /\bcore (?:cpi|inflation)\b/i, 'yoy'), F('PCEPILFE', 'US core PCE prices', /\bcore pce\b|\bpce\b/i, 'yoy'), F('UNRATE', 'US unemployment rate', /\b(?:us )?unemployment(?: rate)?\b|\bjobless rate\b/i, '%'), F('PAYEMS', 'US payrolls (jobs)', /\bpayrolls?\b|\bjobs (?:report|added)\b|\bnonfarm\b/i, 'k'), F('ICSA', 'US first-time jobless claims', /\b(?:jobless|unemployment|initial) claims\b/i, 'n'), F('GDPC1', 'US real GDP', /\bgdp\b/i, 'yoy'),
  F('WALCL', "Fed's balance sheet", /\bfed(?:eral reserve)?(?:['’]?s)? balance sheet\b|\bbalance sheet of the fed\b/i, 'm$'), F('WRESBAL', 'Bank reserves at the Fed', /\bbank reserves\b|\breserve balances\b/i, 'm$'), F('RRPONTSYD', "Fed's overnight reverse repo", /\breverse repo\b|\brrp\b/i, 'b$'), F('M2SL', 'US money supply M2', /\bm2\b|\bmoney supply\b/i, 'b$yoy'), F('WTREGEN', "Treasury's cash at the Fed (TGA)", /\btga\b|\btreasury(?:['’]?s)? (?:general account|cash)\b/i, 'm$'),
  F('BAMLH0A0HYM2', 'High-yield (junk) bond spread', /\b(?:high[- ]yield|junk|hy)(?: bond)? spreads?\b|\bcredit spreads?\b/i, '%'), F('BAMLC0A0CM', 'Investment-grade bond spread', /\b(?:investment[- ]grade|ig)(?: bond)? spreads?\b/i, '%'), F('T10YIE', '10-year breakeven inflation', /\bbreakevens?\b|\binflation expectations?\b/i, '%'), F('DFII10', '10-year real yield', /\breal (?:yield|rate)s?\b/i, '%'), F('NFCI', 'Chicago Fed financial conditions index', /\bfinancial conditions\b|\bnfci\b/i, 'z'), F('UMCSENT', 'Consumer sentiment (University of Michigan)', /\bconsumer (?:sentiment|confidence)\b/i, 'z'), F('INDPRO', 'US industrial production', /\bindustrial production\b/i, 'yoy'), F('RSAFS', 'US retail sales', /\bretail sales\b/i, 'yoy'), F('HOUST', 'US housing starts', /\bhousing starts\b/i, 'n'), F('CSUSHPISA', 'US home prices (Case-Shiller)', /\b(?:home|house|housing) prices?\b/i, 'yoy'),
];
// which series a question is about, in the order they are mentioned
function named(q) {
  const out = [];
  for (const s of LIST) { const m = s.re.exec(q); if (m) out.push([m.index, m[0].length, s]); }
  out.sort((a, b) => a[0] - b[0] || b[1] - a[1]);
  const keep = [];
  for (const x of out) if (!keep.some((k) => x[0] >= k[0] && x[0] < k[0] + k[1] && k[1] > x[1])) keep.push(x);
  const ids = new Set(keep.map((k) => k[2].id));
  if (ids.has('BZ=F')) return keep.map((k) => k[2]).filter((s) => s.id !== 'CL=F' || /\bwti\b/i.test(q));
  if (ids.has('MORTGAGE30US')) return keep.map((k) => k[2]).filter((s) => s.id !== 'DGS30');
  if (ids.has('CPILFESL')) return keep.map((k) => k[2]).filter((s) => s.id !== 'CPIAUCSL' || /\bheadline\b/i.test(q));
  return keep.map((k) => k[2]);
}

const day = (t) => new Date(t).toISOString().slice(0, 10), fix = (v, d) => (Math.round(v * 10 ** d) / 10 ** d).toLocaleString('en-US', { minimumFractionDigits: 0, maximumFractionDigits: d });
function show(s, v) {
  const u = s.unit;
  if (u === '$') return '$' + (Math.abs(v) >= 1000 ? fix(v, 0) : fix(v, 2)); if (u === '%') return fix(v, 2) + '%'; if (u === 'pts') return fix(v, 2); if (u === 'fx') return fix(v, v > 20 ? 2 : 4);
  if (u === 'm$') return v >= 1e6 ? `$${fix(v / 1e6, 2)} trillion` : `$${fix(v / 1e3, 0)} billion`; if (u === 'b$' || u === 'b$yoy') return v >= 1000 ? `$${fix(v / 1e3, 2)} trillion` : `$${fix(v, 1)} billion`;
  if (u === 'k') return fix(v / 1000, 2) + ' million'; if (u === 'n') return fix(v, 0); return fix(v, 2);
}
const rate = (s) => s.unit === '%' || s.unit === 'z';
const move = (s, a, b) => (rate(s) ? `${b - a >= 0 ? '+' : '-'}${fix(Math.abs(b - a), 2)}${s.unit === '%' ? ' points' : ''}` : `${b / a - 1 >= 0 ? '+' : '-'}${fix(Math.abs(b / a - 1) * 100, 1)}%`);
const at = (P, t) => { let lo = 0, hi = P.length - 1, k = -1; while (lo <= hi) { const m = (lo + hi) >> 1; if (P[m][0] <= t) { k = m; lo = m + 1; } else hi = m - 1; } return k < 0 ? null : P[k]; };

// P: [[time, value]] oldest first. want: what the question asks (years, days, extremes). -> [text], most useful first
function statements(s, P, want = {}, now = Date.now()) {
  const out = []; if (!P.length) return out;
  const last = P[P.length - 1], first = P[0], mo = (n) => { const d = new Date(last[0]); d.setUTCMonth(d.getUTCMonth() - n); return d.getTime(); }, yoyish = s.unit === 'yoy' || s.unit === 'b$yoy', gap = P.length > 3 ? (P[P.length - 1][0] - P[P.length - 4][0]) / 3 / DAY : 1;
  const back = (n) => { const x = at(P, mo(n)); return x && x[0] < last[0] ? x : null; }, name = s.n;
  const yoyAt = (t) => { const b = at(P, t), d = new Date(b ? b[0] : t); d.setUTCFullYear(d.getUTCFullYear() - 1); const a = b && at(P, d.getTime() + 3 * DAY); return a && b[0] - a[0] > 330 * DAY ? { v: (b[1] / a[1] - 1) * 100, d: b[0] } : null; };
  const pct = (v) => `${v < 0 ? '-' : '+'}${fix(Math.abs(v), 1)}%`, mon = (t) => (gap > 20 ? day(t).slice(0, 7) : day(t));
  if (yoyish) {
    const y = yoyAt(last[0]), y3 = yoyAt(mo(3)), y12 = yoyAt(mo(12));
    if (y) out.push(`${name}: ${pct(y.v)} from a year earlier in ${mon(y.d)}${y3 ? `; it was ${pct(y3.v)} three months before (${mon(y3.d)})` : ''}${y12 ? ` and ${pct(y12.v)} a year before (${mon(y12.d)})` : ''}.`);
    if (s.unit === 'b$yoy') out.push(`${name} level: ${show(s, last[1])} in ${mon(last[0])}.`);
  } else {
    const p = P.length > 1 ? P[P.length - 2] : null, bits = [[1, '1 month'], [3, '3 months'], [6, '6 months'], [12, '1 year']].map(([n, w]) => { const b = back(n); return b ? `${move(s, b[1], last[1])} over ${w}` : ''; }).filter(Boolean);
    out.push(`${name}: ${show(s, last[1])} on ${day(last[0])}${p ? ` (${move(s, p[1], last[1])} from the reading before)` : ''}. Changes: ${bits.join(', ')}.`);
    const yr = P.filter((x) => x[0] >= last[0] - 365 * DAY); if (yr.length > 10) { const hi = yr.reduce((a, b) => (b[1] > a[1] ? b : a)), lo = yr.reduce((a, b) => (b[1] < a[1] ? b : a)); out.push(`${name}, last 12 months: highest ${show(s, hi[1])} on ${day(hi[0])}, lowest ${show(s, lo[1])} on ${day(lo[0])}.`); }
  }
  const val = (x) => (yoyish ? (() => { const y = yoyAt(x[0]); return y ? pct(y.v) + ' from a year earlier' : null; })() : show(s, x[1]));
  for (const y of want.years || []) {
    const A = Date.UTC(y, 0, 1), B = Date.UTC(y + 1, 0, 1), I = P.filter((x) => x[0] >= A && x[0] < B); if (!I.length) { out.push(`${name}: no readings for ${y} (the record runs from ${day(first[0])}).`); continue; }
    const e = I[I.length - 1], b = at(P, A - 1), whole = e[0] > B - 20 * DAY || y < new Date(now).getUTCFullYear();
    if (yoyish) { const R = I.map((x) => ({ x, y: yoyAt(x[0]) })).filter((r) => r.y); if (R.length) { const hi = R.reduce((a, c) => (c.y.v > a.y.v ? c : a)), lo = R.reduce((a, c) => (c.y.v < a.y.v ? c : a)), z = R[R.length - 1]; out.push(`${name} in ${y}, change from a year earlier: highest ${pct(hi.y.v)} in ${mon(hi.x[0])}, lowest ${pct(lo.y.v)} in ${mon(lo.x[0])}, ${pct(z.y.v)} in ${mon(z.x[0])}.`); } continue; }
    const hi = I.reduce((a, c) => (c[1] > a[1] ? c : a)), lo = I.reduce((a, c) => (c[1] < a[1] ? c : a));
    out.push(`${name} in ${y}: ${b ? `${rate(s) ? 'from ' + show(s, b[1]) + ' to ' + show(s, e[1]) + ', a change of ' : ''}${move(s, b[1], e[1])}${whole ? ' over the year' : ' so far'}; ` : ''}highest ${show(s, hi[1])} on ${day(hi[0])}, lowest ${show(s, lo[1])} on ${day(lo[0])}${s.src === 'y' && !rate(s) ? ` (price only, dividends left out${I.length < 20 && gap < 20 ? '; month-end closes' : ''})` : ''}.`);
  }
  for (const d of want.days || []) { const t = Date.parse(iso(d)); const x = at(P, d.d ? t + DAY - 1 : Date.UTC(d.y, d.m, 1) - 1); const v = x && val(x); if (v && x[0] > t - 45 * DAY) out.push(`${name} on ${gap > 20 ? day(x[0]).slice(0, 7) : day(x[0])}: ${v}.`); }
  if (want.bestYear && !yoyish && !rate(s)) {
    const Y = [], from = want.since || new Date(first[0]).getUTCFullYear() + 1; for (let y = from; y < new Date(now).getUTCFullYear(); y++) { const b = at(P, Date.UTC(y, 0, 1) - 1), e = at(P, Date.UTC(y + 1, 0, 1) - 1); if (b && e && e[0] > b[0]) Y.push([y, (e[1] / b[1] - 1) * 100]); }
    if (Y.length > 1) { Y.sort((a, b) => b[1] - a[1]); const w = (L) => L.map(([y, v]) => `${y} (${pct(v)})`).join(', '); out.push(`${name}, whole years since ${from}: best ${w(Y.slice(0, 3))}; worst ${w(Y.slice(-3).reverse())} (price only).`); }
  }
  if (want.record || want.since) {
    const Q = want.since ? P.filter((x) => x[0] >= Date.UTC(want.since, 0, 1)) : P;
    if (Q.length > 2) {
      if (yoyish) { const R = Q.map((x) => ({ x, y: yoyAt(x[0]) })).filter((r) => r.y); if (R.length) { const hi = R.reduce((a, c) => (c.y.v > a.y.v ? c : a)), lo = R.reduce((a, c) => (c.y.v < a.y.v ? c : a)); out.push(`${name} since ${day(R[0].x[0]).slice(0, 4)}, change from a year earlier: highest ${pct(hi.y.v)} in ${mon(hi.x[0])}, lowest ${pct(lo.y.v)} in ${mon(lo.x[0])}.`); } } else {
        const hi = Q.reduce((a, c) => (c[1] > a[1] ? c : a)), lo = Q.reduce((a, c) => (c[1] < a[1] ? c : a)); out.push(`${name} since ${day(Q[0][0])}: highest ${show(s, hi[1])} on ${day(hi[0])}, lowest ${show(s, lo[1])} on ${day(lo[0])}; now ${show(s, last[1])}, ${move(s, hi[1], last[1])} from that high.`);
        if (want.since) out.push(`${name} from ${show(s, Q[0][1])} on ${day(Q[0][0])} to ${show(s, last[1])} on ${day(last[0])}: ${move(s, Q[0][1], last[1])}.`);
      }
    }
  }
  return out;
}

class Series {
  constructor({ fetchJson, proxy, now = Date.now }) { Object.assign(this, { fetchJson, proxy, now }); this.kept = new Map(); }
  async points(s, long) {
    const key = s.id + (long ? '|all' : ''), k = this.kept.get(key) || this.kept.get(s.id + '|all'); if (k && this.now() - k.at < 10 * 60000) return k.P;
    let P = [];
    if (s.src === 'f') P = fredPoints(await this.fetchJson(`${this.proxy}/series?id=${encodeURIComponent('fred:' + s.id)}`));
    else P = bars(await this.fetchJson(`${this.proxy}/yf-ohlc?symbol=${encodeURIComponent(s.id)}&range=${long ? 'max' : '2y'}&interval=1d${long || !/^[A-Z]{1,5}$/.test(s.id) ? '&nowarehouse=1' : ''}`));
    if (P.length) this.kept.set(s.src === 'f' ? s.id + '|all' : key, { at: this.now(), P }); return P;
  }
}
const okPoint = (x) => Number.isFinite(x[0]) && Number.isFinite(x[1]);
function bars(d) { const L = d && (d.bars || d.ohlc || d.data || d.candles || (Array.isArray(d) ? d : [])); return (Array.isArray(L) ? L : []).map((b) => { const t = b.t ?? b.time ?? b.date, c = b.c ?? b.close; return [typeof t === 'number' ? (t < 1e11 ? t * 1000 : t) : Date.parse(t), c === null || c === undefined ? NaN : +c]; }).filter(okPoint).sort((a, b) => a[0] - b[0]); }
function fredPoints(d) { const L = d && (d.points || d.observations || d.obs || d.series || d.data || d.bars || (Array.isArray(d) ? d : [])); return (Array.isArray(L) ? L : []).map((b) => (Array.isArray(b) ? [typeof b[0] === 'number' ? b[0] : Date.parse(b[0]), b[1] === null ? NaN : +b[1]] : [Date.parse(b.date ?? b.d ?? b.t ?? b.time), b.value === '.' ? NaN : +(b.value ?? b.v ?? b.c)])).filter(okPoint).sort((a, b) => a[0] - b[0]); }
// the same series on the app's chart
const chartId = (s) => s.chart || (s.src === 'f' ? 'FRED:' + s.id : s.id.replace(/^\^/, '').replace(/=F$/, '1!').replace(/-USD$/, 'USD').replace(/^([A-Z]{3})=X$/, 'USD$1').replace(/=X$/, ''));
module.exports = { chartId, LIST, named, statements, Series, bars, fredPoints, show, at, move };
