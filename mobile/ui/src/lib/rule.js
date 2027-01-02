// His buy rule on the phone (Khalid, 2027-01-02: no stock buy while the S&P 500, its sector or the stock itself falls in Copp, no stock or ETF buy while
// the dollar rises in Copp). The answer is the site's own (jh-copp-gate.js), handed in; one name's row comes from a 20 KB file. Tested in test/rule.test.mjs.
export const HEAD = 'data/copp-gate.json';
export const shard = (t) => { const c = String(t || '').charAt(0).toUpperCase(); return `data/copp-gate/n/${c >= 'A' && c <= 'Z' ? c : '_'}.json`; };
const MON = 'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec'.split(' '), day = (d) => (d ? `since ${MON[+d.slice(5, 7) - 1]} ${+d.slice(8, 10)}, ${d.slice(0, 4)}` : '');
const W = { r: 'Rising', f: 'Falling' };
// null while the files are still on their way; a name whose kind his rule doesn't cover (cash) has no card
export function card(core, head, part, sym, now) {
  if (!head || !part) return null;
  const g = new core.Gate(head, part, now), v = g.of(sym); if (v.k === 'outside' || v.k === 'cash') return null;
  const row = g.find(sym) || [], sec = g.sec[v.fund] || {}, l = [];
  if (v.spx !== undefined) l.push(['S&P 500', v.spx, g.spx.since, v.spx === 'r']);
  if (v.sector !== undefined) l.push([sec.name ? `Its sector, ${sec.name.charAt(0).toLowerCase() + sec.name.slice(1)}` : 'Its sector', v.sector, sec.since, v.sector === 'r']);
  l.push([`${sym} itself`, v.own, row[3], v.own === 'r'], ['The dollar', v.dxy, g.dxy.since, v.dxy === 'f']);
  return { open: v.open, big: v.open ? 'May be bought' : 'Watch, no buy now', rows: l.map(([n, s, since, ok]) => ({ n, s: W[s] || 'No reading', since: s ? day(since) : '', ok })), stale: v.by[0] === 'stale' };
}
// a list of the system's own picks while his rule is shut: the names are to watch
export const shut = (d) => !!(d && d.copp && d.copp.open === false);
