// The charts that are ready to post, made from the Money screen's figures: a title, the figure, a plain sentence and words to start
// from. Pure, tested in test/moves.test.mjs. Every one of them rests on official figures only.
import { auctionWord, billions, lastWeek, repoWord } from './cash.js';
const last = (v) => v && v[v.length - 1], kind = (t) => (/Week|Day/.test(t) ? 'bill' : /^(20|30)-/.test(t) ? 'bond' : 'note'), low = (s) => s.charAt(0).toLowerCase() + s.slice(1);
const md = (d) => new Date(d + 'T12:00:00Z').toLocaleDateString('en-US', { timeZone: 'UTC', month: 'long', day: 'numeric' });
const FED = 'Federal Reserve', NYF = 'New York Fed', UST = 'US Treasury', bn = (v) => '$' + Math.round(v) + 'B', tn = (v) => '$' + v.toFixed(1) + 'T', two = (v) => v.toFixed(2) + '%';
const yearAgo = (v) => { const z = last(v), t = Date.parse(z[0]) - 364 * 864e5, a = v.find((x) => Date.parse(x[0]) >= t); return a && a !== z ? [a, z] : null; };
const versus = (v, say) => { const y = yearAgo(v); if (!y) return ''; const d = y[1][1] - y[0][1]; return Math.abs(d) < 1e-9 ? 'The same as a year ago' : `${d > 0 ? 'Up' : 'Down'} ${say(Math.abs(d))} in a year`; };
export function posts(d) {
  if (!d) return [];
  const out = [], a = d.auctions.recent.find((x) => /Year/.test(x.t) && d.auctions.terms[x.t]), r = d.repo, f = d.fed;
  if (a) {
    const t = d.auctions.terms[a.t], who = `${a.t} ${kind(a.t)}`, n = Math.min(36, t.d.length);
    out.push({ id: 'auction', name: `The latest ${who} auction`, title: `Demand at the ${who} auction, ${md(a.d)}`, big: `${a.btc.toFixed(2)} bids per dollar`, sub: `${auctionWord(a)}. Usual: ${a.btc0.toFixed(2)}.`, v: t.d.slice(-n).map((x, i) => [x, t.btc.slice(-n)[i]]), bars: true, mid: a.btc0, midName: 'usual', source: UST, axis: (v) => v.toFixed(1), words: `The Treasury sold ${billions(a.size)} of ${a.t} ${kind(a.t)}s on ${md(a.d)}. It got ${a.btc.toFixed(2)} in bids for each dollar sold, against a usual ${a.btc0.toFixed(2)}. ${auctionWord(a)}.` });
    out.push({ id: 'yield', name: `What ${a.t} money costs the Treasury`, title: `Yield paid at each ${who} auction`, big: `${a.y.toFixed(3)}%`, sub: `The yield at the ${md(a.d)} sale`, v: t.d.map((x, i) => [x, t.y[i]]), color: '#ffc145', source: UST, axis: two, words: `The US Treasury paid ${a.y.toFixed(3)}% to borrow for ${a.t.replace('-Year', '')} years on ${md(a.d)}.` });
  }
  if (r.sofr.length) out.push({ id: 'repo', name: 'Overnight repo against the Fed’s range', title: 'The overnight repo rate (SOFR) and the Fed’s range', big: two(last(r.sofr)[1]), sub: repoWord(r).text.replace(/^[^,]*, /, '').replace(/^./, (c) => c.toUpperCase()), v: r.sofr, band: [r.low, r.high], source: NYF, axis: two, words: repoWord(r).text });
  if (f.weeks.length) out.push({ id: 'buying', name: 'The Fed’s weekly buying', title: 'Treasuries the Fed bought each week', big: billions(last(f.weeks)[1] || 0), sub: lastWeek(f), v: f.weeks.map((x) => [x[0], x[1] || 0]), bars: true, color: '#2fdb93', source: NYF, axis: bn, words: lastWeek(f) });
  const plain = [['assets', f.assets, 'The Fed’s balance sheet', 'Everything the Federal Reserve owns', tn, 1000, '#5b9dff', FED], ['reserves', f.reserves, 'Bank reserves', 'Cash that banks keep at the Fed', tn, 1000, '#b18cff', FED], ['cash', f.cash, 'The Treasury’s cash', 'Cash in the Treasury’s account at the Fed', bn, 1, '#ffc145', FED], ['fails', r.fails, 'Treasury deliveries that failed', 'Treasuries dealers did not deliver on time, each week', bn, 1, '#ff6076', NYF], ['rrp', r.rrp, 'Cash parked at the Fed', 'The Fed’s reverse repo facility', bn, 1, '#ffc145', NYF]];
  for (const [id, v, name, title, axis, k, color, source] of plain) if (v && v.length > 30) { const z = last(v), say = (x) => billions(x * k), y = versus(v, say); out.push({ id, name, title, big: say(z[1]), sub: `${y ? y + '. ' : ''}Week of ${md(z[0])}`, v, color, source, axis, words: `${title}: ${say(z[1])}.${y ? ` ${y}.` : ''}` }); }
  if (d.buybacks.length > 5) { const b = [...d.buybacks].reverse().map((x) => [x.d, x.bn]), z = last(b); out.push({ id: 'buybacks', name: 'The Treasury buying back its bonds', title: 'Bonds the Treasury bought back at each operation', big: billions(z[1]), sub: `Bought on ${md(z[0])}, out of ${billions(d.buybacks[0].offered)} offered`, v: b, bars: true, color: '#b18cff', source: UST, axis: (v) => '$' + v.toFixed(1) + 'B', words: `The US Treasury bought back ${billions(z[1])} of its own bonds on ${md(z[0])}. Holders offered ${billions(d.buybacks[0].offered)}.` }); }
  return out;
}
