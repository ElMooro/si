// The sentences of the Money screen. Pure, tested in test/moves.test.mjs.
export const billions = (v) => { if (v == null) return '–'; const a = Math.abs(v), s = v < 0 ? '−' : ''; return a >= 1000 ? `${s}$${(a / 1000).toFixed(2)} trillion` : a >= 1 ? `${s}$${a >= 100 ? Math.round(a) : +a.toFixed(1)} billion` : `${s}$${Math.round(a * 1000)} million`; };
// How the bidding compares with the last five years of the same maturity.
export function auctionWord(a) {
  const r = a.rank; if (r == null) return 'Sold too rarely to compare';
  return r >= 90 ? 'Very strong demand, among the best in five years' : r >= 65 ? `Strong demand, better than ${r}% of the last five years` : r > 35 ? 'Ordinary demand' : r > 10 ? `Soft demand, weaker than ${100 - r}% of the last five years` : 'Weak demand, among the worst in five years';
}
export function repoWord(r) {
  const s = r.sofr[r.sofr.length - 1], lo = r.low[r.low.length - 1], hi = r.high[r.high.length - 1]; if (!s || !lo || !hi) return { text: '' };
  const v = s[1], where = v > hi[1] ? 'above the Fed’s range, so cash is short' : v > hi[1] - 0.03 ? 'at the top of the Fed’s range, so cash is getting tight' : v < lo[1] ? 'below the Fed’s range, so cash is plentiful' : 'inside the Fed’s range, so cash is easy enough to find';
  return { text: `Borrowing overnight costs ${v.toFixed(2)}%, ${where}.` };
}
export function lastWeek(f) {
  const w = f.weeks[f.weeks.length - 1]; if (!w) return '';
  const l = f.weeks.map((x) => x[1] || 0), now = l.slice(-4).reduce((a, b) => a + b, 0), was = l.slice(-8, -4).reduce((a, b) => a + b, 0), k = was ? now / was - 1 : 0;
  return `The Fed bought ${w[1] ? billions(w[1]) : 'no'} ${w[1] ? 'of ' : ''}Treasuries in its last reported week.${l.length >= 8 && was ? ` Over four weeks that is ${billions(now)}, ${Math.abs(k) < 0.1 ? 'the same pace as' : k > 0 ? 'faster than' : 'slower than'} the four before.` : ''}`;
}
