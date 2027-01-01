// The running session on the phone (data/moves/live.json, every five minutes while New York trades, from
// aws/lambdas/justhodl-market-map/source/phone_live.py): the day's change of every S&P 500 stock and fund, and the stocks that move and
// trade most. Pure, tested in test/live.test.mjs.
export const LIVE = 'data/moves/live.json';
export const LISTS = [['up', 'Up'], ['down', 'Down'], ['most', 'Most traded'], ['odd', 'Unusual']];
export const SAID = { up: 'The largest rises.', down: 'The largest falls.', most: 'The most dollars changed hands here.', odd: 'Far more traded than on a usual day; 3× usual is three ordinary days in one.' };
const GOODS = { 'GC=F': 'GCUSD', 'SI=F': 'SIUSD', 'HG=F': 'HGUSD', 'CL=F': 'CLUSD', 'NG=F': 'NGUSD', 'PL=F': 'PLUSD', 'ZC=F': 'ZCUSX', 'KE=F': 'KEUSX', 'ZS=F': 'ZSUSX', 'KC=F': 'KCUSX', 'CC=F': 'CCUSD' };
const num = (v) => (typeof v === 'number' && isFinite(v) ? v : null);
export const row = (r) => ({ sym: r[0], name: r[1] || r[0], ch: r[2], usd: r[3], times: r[4], px: r[5] });
export const list = (d, k) => ((d && d[k]) || []).map(row);
// The day's change of one tile: a stock under its own map, otherwise a fund, a metal, a coin; seen = prices the phone holds itself (the
// index, currencies). The index goes by its fund when no price came.
export const change = (d, id, sym, seen = {}) => num(id === 'stocks' ? d.stocks[sym] : seen[sym] ?? (sym === '^GSPC' ? d.funds.SPY : d.funds[sym] ?? (d.more || {})[GOODS[sym] || sym]));
// A map whose first span is the running (or a newer finished) session. The other spans stay those of its own close. A tile without a price
// of the same session keeps none: two different days never stand side by side.
export function fresh(m, d, seen) {
  if (!m || !d || !d.stocks || m.win[0] !== '1D' || m.id === 'world' || !(d.session > m.d)) return m;
  const put = (r) => { const v = change(d, m.id, r[0], seen), x = [...r]; x[4] = v; return x; }, t = m.t.map(put);
  if (t.filter((r) => r[4] != null).length < t.length * 0.6) return m;
  return { ...m, t, ...(m.first ? { first: put(m.first) } : {}), now: { session: d.session, live: !!d.live, at: d.at } };
}
// The same for a list of rows whose day's change stands at place i (stocks.json, funds.json).
export const renew = (rows, i, d, day, of) => (!d || !d[of] || !(d.session > day) ? null : rows.map((r) => { const x = [...r]; x[i] = num(d[of][r[0]]) ?? null; return x; }));
// "$1.2 billion" of a list, given in millions.
export const traded = (x) => (num(x.usd) == null ? '' : x.usd >= 1000 ? `$${(x.usd / 1000).toFixed(x.usd >= 9950 ? 0 : 1)}B` : `$${x.usd}M`) + (num(x.times) == null || x.usd == null ? '' : `, ${x.times >= 10 ? Math.round(x.times) : x.times}× usual`);
const DAY = (d, o) => new Date(d + 'T12:00:00Z').toLocaleDateString('en-US', { timeZone: 'UTC', ...o });
export const clock = (at, tz = 'America/Chicago') => new Date(at).toLocaleTimeString('en-US', { timeZone: tz, hour: 'numeric', minute: '2-digit' });
// Which day these figures belong to, in words.
export const when = (d) => (!d || !d.session ? '' : d.live && d.at ? `At ${clock(d.at)}, prices about 15 minutes old` : `Close of ${DAY(d.session, { weekday: 'long', month: 'short', day: 'numeric' })}`);
export const title = (d) => (d && d.live ? 'Moving most today' : d ? `Moved most on ${DAY(d.session, { weekday: 'long' })}` : 'Moving most');
