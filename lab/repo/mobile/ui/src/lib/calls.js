// The system's own daily calls in a few words each: its verdict, how strong it is, and what would change it. Pure, tested in
// test/screens.test.mjs. The figures come from the engines' own documents.
const D = (d, o) => new Date(d + 'T12:00:00Z').toLocaleDateString('en-US', { timeZone: 'UTC', ...o });
export const day = (d) => (d ? D(d, { month: 'short', day: 'numeric' }) : '');
export const month = (d) => (d ? D(d, { month: 'short', year: 'numeric' }) : '');
const low = (s) => (s ? s.charAt(0).toLowerCase() + s.slice(1) : ''), up = (s) => (s ? s.charAt(0).toUpperCase() + s.slice(1) : '');
const and = (l) => (l.length < 2 ? l.join('') : `${l.slice(0, -1).join(', ')} and ${l[l.length - 1]}`);
const keep = (s) => (/^(Bitcoin|US|S&P|Nasdaq|Emerging|Japan)/.test(s) ? s : low(s));

export function risk(d) {
  const c = d && d.call; if (!c) return null;
  const on = c.state === 'on';
  return { id: 'risk', name: 'Risk on or off', big: on ? 'Risk on' : 'Risk off', tone: on ? 1 : -1, bar: 100 * c.on / c.of, say: `${c.on} of ${c.of} metrics say on, since ${day(c.since)}`, more: `${on ? 'It turned on' : 'It turned off'} on ${D(c.since, { month: 'long', day: 'numeric' })}. ${c.more ? `${c.more} more have to change sides before it turns ${on ? 'off' : 'on'}.` : ''}` };
}
export function decision(d) {
  const c = d && d.conclusion; if (!c) return null;
  const f = (c.favor || []).map((x) => keep(x.short || x.name)), a = (c.avoid || []).map((x) => keep(x.short || x.name)), t = (d.topics || []).find((x) => /S&P 500/.test(x.name));
  return { id: 'decision', name: 'Final decision', big: up(c.stance_text || c.stance), tone: t && ['A', 'B', 'C'].includes(t.grade) ? (t.call === 'up' ? 1 : t.call === 'down' ? -1 : 0) : 0, say: [f.length ? `Favor ${and(f)}` : '', a.length ? `${f.length ? 'less' : 'Hold less'} ${and(a)}` : ''].filter(Boolean).join(', ') || c.stance, more: c.stance };
}
export function fall(d) {
  const f = d && d.conclusion && d.conclusion.fall; if (!f || f.odds == null) return null;
  const p = Math.round(f.odds * 100), u = Math.round(f.usual * 100);
  return { id: 'fall', name: 'Chance of a 10% fall', big: p + '%', tone: p >= u * 1.25 ? -1 : p <= u * 0.75 ? 1 : 0, bar: p, mark: u, say: `Within 26 weeks. Usually ${u}%`, more: f.text };
}
export function crisis(d) {
  if (!d || d.score == null) return null;
  const s = Math.round(d.score);
  return { id: 'crisis', name: 'Crisis score', big: `${s} of 100`, tone: s >= d.alarm_at ? -1 : s >= 60 ? -1 : s < 40 ? 1 : 0, bar: s, mark: d.alarm_at, say: `${up(String(d.band || '').toLowerCase())}. The alarm is at ${d.alarm_at}` };
}
export function trades(d) {
  const m = d && d.market; if (!m) return null; const shut = !!(d.copp && d.copp.open === false), buy = m.action === 'buy' && !shut, l = (d.picks || []).map((p) => p.t);
  return { id: 'trades', name: 'Best trades', big: buy ? 'Buy' : shut || m.action === 'wait' ? 'Wait' : up(m.action), tone: buy ? 1 : 0, shut, say: l.length ? `${buy ? 'Today' : shut ? 'To watch' : 'Next in line'}: ${l.slice(0, 4).join(', ')}` : 'No pick today' };
}
const years = (n) => (n >= 730 ? `${(n / 365.25).toFixed(1)} years` : n >= 60 ? `${Math.round(n / 30.4)} months` : `${n} days`);
export { years };
// From the board's own short copy of the large documents.
export function rest(c) {
  const out = []; if (!c) return out;
  if (c.cycle) out.push({ id: 'cycle', name: 'Market cycle', big: c.cycle.state === 'bull' ? 'Bull market' : 'Bear market', tone: c.cycle.state === 'bull' ? 1 : -1, say: `S&P 500, for ${years(c.cycle.age)}. ${c.cycle.bulls} of ${c.cycle.of} markets ${c.cycle.state === 'bull' ? 'too' : 'are in a bull market'}` });
  if (c.theme) out.push({ id: 'theme', name: 'Hottest themes', big: c.theme.best[0][0], tone: 0, say: `Then ${and(c.theme.best.slice(1).map((x) => low(x[0])))}` });
  if (c.boom) out.push({ id: 'boom', name: 'Booms and busts ahead', big: trade(c.boom.best[0][0]), tone: 0, say: `Strongest signs. Weakest: ${trade(c.boom.worst[0][0]).toLowerCase()}` });
  if (c.hide) out.push({ id: 'hide', name: 'Where to hide', big: up(c.hide.best[0][0].replace(/^Cash: /, '')), tone: 0, say: `Held up in ${c.hide.best[0][1]} of ${c.hide.best[0][2]} crises` });
  if (c.his) out.push({ id: 'his', name: 'Your own indicators', big: `${c.his.danger} of ${c.his.of_danger} warn`, tone: c.his.danger > c.his.of_danger / 3 ? -1 : 0, say: `Danger signs from your notes. ${c.his.chance} of ${c.his.of_chance} chance signs are lit` });
  return out;
}
// "Oil & Gas Midstream" is Oil and gas midstream, "REIT - Mortgage" is Mortgage REITs.
export const trade = (s) => { const r = /^REIT - (.+)$/.exec(s || ''); return r ? `${r[1]} REITs` : up(String(s || '').replace(/^Other /, '').replace(/ - /g, ', ').replace(/&/g, 'and').toLowerCase()); };
// "CINEMARK HOLDINGS INC" is Cinemark Holdings: names in capitals are set in ordinary letters, short tickers inside them are left.
export const name = (s) => String(s || '').replace(/,? (INC|CORP|CO|LTD|PLC|LLC|LP|NV|SA|AG|SE)\.?$/i, '').replace(/[A-Z][A-Z']{2,}/g, (w) => (s === s.toUpperCase() ? w.charAt(0) + w.slice(1).toLowerCase() : w));
// How each kind of asset did in the falls of the S&P 500 it lived through: the index first, then the best shelter.
export function hiders(d) {
  const l = (d.assets || []).map((a) => { const c = (a.cr || []).filter(Boolean); return { n: a.n, id: a.id, buy: a.buy, of: c.length, rose: c.filter((x) => x[0] > 0).length, mean: c.length ? c.reduce((s, x) => s + x[0], 0) / c.length : null }; }).filter((a) => a.of >= 5);
  return [...l.filter((a) => a.id === 'SP500'), ...l.filter((a) => a.id !== 'SP500').sort((a, b) => b.mean - a.mean)];
}

// Where a metric of risk on or off stands against its own line, in words: a price in percent, a yield or a share in its own number first.
export function stand(x) {
  const n = (v, k) => (v < 0 ? '−' : '') + Math.abs(v).toFixed(k), way = x.gap >= 0 ? 'above' : 'below', names = (String(x.line_words).match(/\(.*\)/) || [''])[0];
  if (x.unit === 'px' || x.unit === 'ratio') return `${Math.abs(x.gap).toFixed(1)}% ${way} ${x.line_words}`;
  if (x.unit === 'of4') return `${Math.round(x.value)} of 4 ${names}`.trim();
  if (/^half of them/.test(x.line_words)) return `${Math.round(x.value)}% of them${names ? ' ' + names : ''}`;
  if (/^minus /.test(x.line_words)) return `${n(x.value, 1)}% from it, the line is ${x.line_words}`;
  const near = Math.abs(x.gap) < 0.005;
  return x.unit === 'pts' ? `${n(x.value, 1)}, ${Math.abs(x.gap).toFixed(1)} ${way} ${x.line_words}` : `${n(x.value, 2)}%, ${near ? 'just' : Math.abs(x.gap).toFixed(2)} ${way} ${x.line_words}`;
}
