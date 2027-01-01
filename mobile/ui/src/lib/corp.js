// What companies do on a day besides reporting: dividends, new listings, splits (data/corp-calendar.json, from justhodl-corp-calendar).
// Pure, tested in test/views.test.mjs.
export const CORP = 'data/corp-calendar.json';
export const KINDS = { div: 'dividends', ipo: 'ipos', split: 'splits' };
const n = (v, d) => v.toLocaleString('en-US', { minimumFractionDigits: d, maximumFractionDigits: d });
const words = (s) => String(s || '').replace(/\s*(Common Stock|Ordinary Shares?|American Depositary Shares?).*$/i, '').trim();
function row(k, x) {
  const size = typeof x.mcap === 'number' ? x.mcap : 0, r = { t: x.t || '', name: words(x.name) || x.t, size, sp: !!x.sp };
  if (k === 'div') return { ...r, right: typeof x.amt === 'number' ? '$' + n(x.amt, x.amt < 0.1 ? 3 : 2) : '–', small: x.special ? 'a one-off' : typeof x.yield === 'number' ? `${n(x.yield, 1)}% a year` : '', pay: x.pay };
  if (k === 'split') return { ...r, right: String(x.ratio || '').replace(/-for-/, ' for '), small: x.reverse ? 'fewer shares' : 'more shares' };
  return { ...r, right: x.range ? '$' + String(x.range).replace(/^\$/, '') : '', small: String(x.status || x.exchange || '').toLowerCase() };
}
// Map of day -> rows, the largest companies first. Hundreds pay a dividend on some days: the S&P 500 and what is worth $10 billion are shown.
export function corpDays(doc, k) {
  const m = new Map();
  for (const d of (doc && doc[KINDS[k]]) || []) { const l = d.rows.map((x) => row(k, x)).filter((x) => x.t && (k !== 'div' || x.sp || x.size >= 1e10)).sort((a, b) => b.size - a.size); if (l.length) m.set(d.date, l); }
  return m;
}
export const NOTE = { div: 'Whoever owns the share before this day gets the dividend. S&P 500 companies and others worth $10 billion and more.', ipo: 'New companies on the US stock market.', split: 'A split changes the number of shares, not what they are worth together.' };
