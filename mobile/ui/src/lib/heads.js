// The words and the order of the News screen. Pure, tested in test/moves.test.mjs.
// Each market is asked for through the fund that follows it; its headlines come from the proxy's /news.
export const MARKETS = [['SPY', '^GSPC', 'S&P 500'], ['TLT', '^TNX', '10-year yield'], ['UUP', 'DX-Y.NYB', 'Dollar'], ['USO', 'CL=F', 'Oil'], ['GLD', 'GC=F', 'Gold'], ['IBIT', 'BTC-USD', 'Bitcoin']];
// Opinion columns, press releases and stock tips are left out: this screen is for what happened.
const OUTLET = /fool|zacks|seeking alpha|24\/?7 wall|defense world|newswire|newsfile|business ?wire|tokenpost|cryptoticker|ambcrypto|invezz|marketbeat|proactive|access ?wire|stocktwits|insider monkey|simply wall/i;
const JUNK = /\b(class action|shareholder alert|investor alert|deadline (alert|reminder)|law (firm|offices)|lawsuit deadline|rosen|pomerantz|securities fraud|transaction in own shares|net asset value|declares (monthly|quarterly) (distribution|dividend)|motley fool|zacks|price target|prediction:|stocks? (to|you|i['’]d) (buy|ride|own)|millionaire|should you (buy|invest)|here['’]?s (where|what|why) i)\b/i;
// Eastern time without a zone, as the source writes it.
const NY = new Intl.DateTimeFormat('en-US', { timeZone: 'America/New_York', hourCycle: 'h23', year: 'numeric', month: 'numeric', day: 'numeric', hour: 'numeric', minute: 'numeric' });
export function whenMs(s) {
  const g = Date.parse(String(s || '').slice(0, 19).replace(' ', 'T') + 'Z'); if (!isFinite(g)) return null;
  const p = {}; for (const x of NY.formatToParts(new Date(g))) p[x.type] = +x.value;
  return g + (g - Date.UTC(p.year, p.month - 1, p.day, p.hour, p.minute, new Date(g).getUTCSeconds()));
}
const bare = (t) => String(t || '').toLowerCase().replace(/[^a-z0-9 ]/g, '').replace(/\s+/g, ' ').trim();
export const tidy = (t) => String(t || '').replace(/&#0?39;|&rsquo;/g, '’').replace(/&amp;/g, '&').replace(/&quot;/g, '"').replace(/\s+/g, ' ').replace(/\s[-–|]\s(Bloomberg\.com|Reuters|WSJ|CNBC|MarketWatch)$/, '').trim();
export function merge(sets, now = Date.now(), days = 4) {
  const seen = new Map(), out = [];
  for (const { sym, name, news } of sets) for (const n of news || []) {
    const at = whenMs(n.date), title = tidy(n.title), k = bare(title).slice(0, 70); if (!at || !title || !/^https:\/\//.test(n.url || '') || JUNK.test(title) || OUTLET.test(n.site || '') || now - at > days * 864e5 || at > now + 36e5) continue;
    const had = seen.get(k); if (had) { if (!had.beside.some((b) => b.sym === sym) && had.beside.length < 3) had.beside.push({ sym, name }); continue; }
    const x = { title, site: tidy(n.site), url: n.url, at, img: /^https:\/\//.test(n.image || '') ? n.image : '', beside: [{ sym, name }] }; seen.set(k, x); out.push(x);
  }
  return out.sort((a, b) => b.at - a.at);
}
// The stocks that went furthest today against their own usual day, so their headlines explain something.
export const movers = (band, most = 6) => ((band && band.items) || []).filter((i) => i.grp === 'movers' && i.chg != null && /^[A-Z.]{1,6}$/.test(i.sym)).sort((a, b) => Math.abs(b.z || b.chg) - Math.abs(a.z || a.chg)).slice(0, most).map((i) => [i.sym, i.sym, i.label.replace(/ \([A-Z.]+\)$/, '')]);
// The day's general headlines name no market, so their own words say which one they belong beside. No match, no place here.
const WORDS = [[/\b(oil|crude|opec|brent|gasoline|diesel)\b/i, 3], [/\b(gold|silver|bullion)\b/i, 4], [/\b(bitcoin|crypto|ether(eum)?|stablecoins?)\b/i, 5], [/\b(dollar|euro|yen|sterling|yuan|currenc(y|ies))\b/i, 2], [/\b(fed|fomc|treasur(y|ies)|yields?|bonds?|inflation|cpi|payrolls|jobless|rate (cut|hike)s?|interest rates?)\b/i, 1], [/\b(s&p|stock market|stocks|wall street|nasdaq|dow|tariffs?|economy|gdp|recession)\b/i, 0]];
export const general = (d) => ((d && d.news) || []).filter((n) => !n.ticker).map((n) => { const w = WORDS.find(([r]) => r.test(n.title)); return w && { i: w[1], n: { title: n.title, site: n.source, url: n.url, date: n.date } }; }).filter(Boolean).map(({ i, n }) => ({ sym: MARKETS[i][1], name: MARKETS[i][2], news: [n] }));
export const since = (at, now = Date.now()) => { const m = Math.max(1, Math.round((now - at) / 60000)); return m < 60 ? `${m} min ago` : m < 1440 ? `${Math.round(m / 60)} h ago` : new Date(at).toLocaleDateString('en-US', { timeZone: 'America/Chicago', weekday: 'short', month: 'short', day: 'numeric' }); };
// A company's own feed also brings stories on others: the ones that name it (or its ticker) stand alone when there are enough of them.
export function about(l, sym, name) {
  const w = String(name || '').replace(/^the /i, '').split(/[\s,.]+/)[0].toLowerCase(), own = l.filter((x) => new RegExp(`\\b${String(sym).replace(/[^A-Z0-9]/g, '.')}\\b`).test(x.title) || (w.length > 2 && x.title.toLowerCase().includes(w)));
  return own.length >= 3 ? own : l;
}
